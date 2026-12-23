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

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.UncheckedExecutionException;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.node.NodeInfo;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.DataSize.Unit;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.FeaturesConfig;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.block.BlockAssertions;
import io.trino.connector.CatalogHandle;
import io.trino.connector.ConnectorServices;
import io.trino.connector.ConnectorServicesProvider;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.BaseTestSqlTaskManager.MockLocationFactory;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.SqlTask;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.StageId;
import io.trino.execution.TaskFailureListener;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInitialization;
import io.trino.execution.TaskManagementExecutor;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TaskState;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PagesSerdeUtil;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.buffer.SpillableOutputBufferConfig;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.timesharing.TimeSharingTaskExecutor;
import io.trino.execution.v2.spill.TieredSpillConfig;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.metadata.LanguageFunctionProvider;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.catalog.CatalogProperties;
import io.trino.spiller.LocalSpillManager;
import io.trino.spiller.NodeSpillConfig;
import io.trino.util.EmbedVersion;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Maps.uniqueIndex;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.StandardErrorCode.PAGE_TOO_LARGE;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_MISMATCH;
import static io.trino.spi.StandardErrorCode.SERVER_SHUTTING_DOWN;
import static io.trino.spi.exchange.ExchangeId.createRandomExchangeId;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertThatTrinoException;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestLocalDirectExchangeClient
{
    private static final OutputBufferId BUFFER_0 = new OutputBufferId(0);
    private static final DataSize MAX_RESPONSE_SIZE = DataSize.of(10, Unit.MEGABYTE);
    private static final DataSize MAX_RESPONSE_CONTENT_LENGTH = DataSize.of(32, Unit.MEGABYTE);
    private static final Duration ASSERT_EVENTUALLY_TIMEOUT = new Duration(10, SECONDS);

    private final AtomicInteger querySequence = new AtomicInteger();
    private NodeInfo nodeInfo;
    private TaskExecutor taskExecutor;
    private TaskManagementExecutor taskManagementExecutor;
    private ExchangeManagerRegistry exchangeManagerRegistry;
    private SqlTaskManager sqlTaskManager;
    private ScheduledExecutorService scheduler;
    private ExecutorService callbackExecutor;
    private PagesSerdeFactory serdeFactory;
    private HttpClient failingHttpClient;

    @BeforeAll
    public void setUp()
    {
        nodeInfo = new NodeInfo("test");
        taskExecutor = new TimeSharingTaskExecutor(8, 16, 3, 4, Ticker.systemTicker());
        taskExecutor.start();
        taskManagementExecutor = new TaskManagementExecutor();
        exchangeManagerRegistry = new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig());
        sqlTaskManager = createSqlTaskManager(taskManagementExecutor, new TaskManagerConfig());
        scheduler = newScheduledThreadPool(4, daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        callbackExecutor = Executors.newSingleThreadExecutor(daemonThreadsNamed(getClass().getSimpleName() + "-cb-%s"));
        serdeFactory = createTestingPagesSerdeFactory(LZ4);
        failingHttpClient = new TestingHttpClient(_ -> {
            throw new AssertionError("HTTP client should not be invoked for local task");
        }, scheduler);
    }

    @AfterAll
    public void tearDown()
    {
        sqlTaskManager.close();
        taskExecutor.stop();
        taskManagementExecutor.close();
        scheduler.shutdownNow();
        callbackExecutor.shutdownNow();
    }

    @Test
    @Timeout(30)
    public void testLocalTaskDirectPullZeroHttp()
            throws Exception
    {
        TaskId taskId = nextTaskId();
        URI location = taskLocation(taskId);

        try (DirectExchangeClient client = createClient(failingHttpClient, (_, _) -> {})) {
            client.addLocation(taskId, location, nodeInfo.getInstanceId());
            client.noMoreLocations();
            ListenableFuture<Void> blocked = client.isBlocked();
            assertThat(blocked.isDone()).isFalse();

            startLocalTask(taskId, ImmutableSet.of(SPLIT), true);

            int pagesReceived = drainPages(client, blocked);
            assertThat(pagesReceived).isEqualTo(1);

            DirectExchangeClientStatus status = client.getStatus();
            assertThat(status.getSuccessfulRequestsCount()).isZero();
            PageBufferClientStatus clientStatus = getOnlyElement(client.getPageBufferClientStatuses());
            assertThat(clientStatus.getHttpRequestState()).isEqualTo("local");
            assertThat(clientStatus.getPagesReceived()).isEqualTo(1);
            assertThat(clientStatus.getRowsReceived()).isEqualTo(1);
            assertThat(clientStatus.getRequestsScheduled()).isZero();
            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(sqlTaskManager.getTaskInfo(taskId).taskStatus().state()).isEqualTo(TaskState.FINISHED));
        }
    }

    @Test
    @Timeout(30)
    public void testExplicitAcknowledgeReleasesProducerBuffer()
    {
        TaskId taskId = nextTaskId();
        // Keep consumer buffer full after the first page so no follow-up read masks an explicit acknowledge
        DirectExchangeBuffer smallBuffer = new StreamingDirectExchangeBuffer(scheduler, DataSize.ofBytes(1));

        try (DirectExchangeClient client = createClient(
                failingHttpClient,
                smallBuffer,
                MAX_RESPONSE_SIZE,
                MAX_RESPONSE_CONTENT_LENGTH,
                true,
                (_, _) -> {},
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"))) {
            client.addLocation(taskId, taskLocation(taskId), nodeInfo.getInstanceId());
            startLocalTask(taskId, ImmutableSet.of(SPLIT), false);

            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(client.getStatus().getBufferedPages()).isEqualTo(1));
            // Without polling the consumer, explicit acknowledge must release the page from the producer buffer
            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(sqlTaskManager.getTaskInfo(taskId).outputBuffers().totalBufferedPages()).isZero());
        }
    }

    @Test
    @Timeout(30)
    public void testMixedLocalAndRemoteAndNodeInstanceMismatch()
            throws Exception
    {
        TaskId localTaskId = nextTaskId();
        URI localLocation = taskLocation(localTaskId);
        TaskId mismatchedTaskId = new TaskId(localTaskId.stageId(), 1, 0);
        URI mismatchedLocation = taskLocation(mismatchedTaskId);

        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(MAX_RESPONSE_SIZE);
        Slice remoteSlice = serdeFactory.createSerializer(Optional.empty())
                .serialize(new Page(BlockAssertions.createLongSequenceBlock(0, 7)));
        processor.addPage(mismatchedLocation, remoteSlice);
        processor.setComplete(mismatchedLocation);

        try (DirectExchangeClient client = createClient(new TestingHttpClient(processor, scheduler), (_, _) -> {})) {
            client.addLocation(localTaskId, localLocation, nodeInfo.getInstanceId());
            // Same host:port with different nodeInstanceId must fall back to HTTP
            client.addLocation(mismatchedTaskId, mismatchedLocation, "different-node-instance-id");
            client.noMoreLocations();

            startLocalTask(localTaskId, ImmutableSet.of(SPLIT), true);

            int totalPages = drainPages(client, null);
            assertThat(totalPages).isEqualTo(2);
            Map<URI, PageBufferClientStatus> statuses = uniqueIndex(client.getPageBufferClientStatuses(), PageBufferClientStatus::getUri);
            assertThat(statuses).containsOnlyKeys(localLocation, mismatchedLocation);
            assertThat(statuses.get(localLocation).getHttpRequestState()).isEqualTo("local");
            assertThat(statuses.get(localLocation).getPagesReceived()).isEqualTo(1);
            assertThat(statuses.get(localLocation).getRowsReceived()).isEqualTo(1);
            assertThat(statuses.get(mismatchedLocation).getHttpRequestState()).isNotEqualTo("local");
            assertThat(statuses.get(mismatchedLocation).getPagesReceived()).isEqualTo(1);
            assertThat(statuses.get(mismatchedLocation).getRowsReceived()).isEqualTo(7);
        }
    }

    @Test
    @Timeout(30)
    public void testLocalProducerFailure()
            throws Exception
    {
        TaskId failedTaskId = nextTaskId();
        AtomicReference<Throwable> reportedFailure = new AtomicReference<>();
        try (DirectExchangeClient client = createClient(failingHttpClient, (_, cause) -> reportedFailure.set(cause))) {
            // Start producer with a partitioned buffer so the read parks on a real PartitionedOutputBuffer
            startLocalTask(failedTaskId, ImmutableSet.of(), false);
            client.addLocation(failedTaskId, taskLocation(failedTaskId), nodeInfo.getInstanceId());
            client.noMoreLocations();

            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(getOnlyElement(client.getPageBufferClientStatuses()).getState()).isEqualTo("running"));

            ListenableFuture<Void> blocked = client.isBlocked();
            sqlTaskManager.failTask(failedTaskId, new RuntimeException("producer failed"));

            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () -> {
                assertThat(reportedFailure.get()).isNotNull();
                assertThatTrinoException(reportedFailure.get()).hasErrorCode(REMOTE_TASK_FAILED);
            });
            assertThat(client.isFinished()).isFalse();
            assertThatThrownBy(() -> blocked.get(50, MILLISECONDS)).isInstanceOf(TimeoutException.class);

            client.close();
            blocked.get(10, SECONDS);
            assertThat(client.isFinished()).isTrue();
        }
    }

    @Test
    @Timeout(30)
    public void testLocalEarlyCloseWhileReadPending()
    {
        TaskId taskId = nextTaskId();
        DirectExchangeClient client = createClient(failingHttpClient, (_, _) -> {});
        startLocalTask(taskId, ImmutableSet.of(), false);
        client.addLocation(taskId, taskLocation(taskId), nodeInfo.getInstanceId());
        client.noMoreLocations();

        // Wait until the local read is actively parked on the producer buffer
        assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                assertThat(getOnlyElement(client.getPageBufferClientStatuses()).getState()).isEqualTo("running"));

        client.close();

        assertThat(client.isFinished()).isTrue();
        assertThat(client.pollPage()).isNull();
        assertThat(getOnlyElement(client.getPageBufferClientStatuses()).getState()).isEqualTo("closed");
        assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                assertThat(getOnlyElement(sqlTaskManager.getTaskInfo(taskId).outputBuffers().pipelinedBufferStates().orElseThrow()).finished()).isTrue());
    }

    @Test
    @Timeout(30)
    public void testLocalOversizedResponse()
    {
        TaskId oversizedTaskId = nextTaskId();
        AtomicReference<Throwable> sizeFailure = new AtomicReference<>();
        DataSize smallLimit = DataSize.ofBytes(16);
        try (DirectExchangeClient smallLimitClient = createClient(
                failingHttpClient,
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(1, Unit.MEGABYTE)),
                smallLimit,
                smallLimit,
                true,
                (_, cause) -> sizeFailure.set(cause),
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"))) {
            smallLimitClient.addLocation(oversizedTaskId, taskLocation(oversizedTaskId), nodeInfo.getInstanceId());
            smallLimitClient.noMoreLocations();
            startLocalTask(oversizedTaskId, ImmutableSet.of(SPLIT), true);

            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () -> {
                assertThat(sizeFailure.get()).isNotNull();
                assertThatTrinoException(sizeFailure.get()).hasErrorCode(PAGE_TOO_LARGE);
            });
            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(sqlTaskManager.getTaskInfo(oversizedTaskId).taskStatus().state()).isEqualTo(TaskState.FINISHED));
        }
    }

    @Test
    @Timeout(30)
    public void testMemoryLimitFailureInCallback()
            throws Exception
    {
        LocalMemoryContext memoryContext = createTaskContext(callbackExecutor, scheduler, TEST_SESSION, DataSize.ofBytes(1))
                .newAggregateMemoryContext()
                .newLocalMemoryContext("test");

        TaskId taskId = nextTaskId();
        AtomicReference<Throwable> reportedFailure = new AtomicReference<>();
        try (DirectExchangeClient client = createClient(
                failingHttpClient,
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(1, Unit.MEGABYTE)),
                MAX_RESPONSE_SIZE,
                MAX_RESPONSE_CONTENT_LENGTH,
                true,
                (_, cause) -> reportedFailure.set(cause),
                memoryContext)) {
            client.addLocation(taskId, taskLocation(taskId), nodeInfo.getInstanceId());
            client.noMoreLocations();
            ListenableFuture<Void> blocked = client.isBlocked();

            startLocalTask(taskId, ImmutableSet.of(SPLIT), true);

            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () -> {
                assertThat(reportedFailure.get()).isNotNull();
                assertThatTrinoException(reportedFailure.get()).hasErrorCode(EXCEEDED_LOCAL_MEMORY_LIMIT);
            });
            blocked.get(10, SECONDS);
            assertTrinoExceptionThrownBy(client::pollPage)
                    .hasErrorCode(EXCEEDED_LOCAL_MEMORY_LIMIT);
            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(sqlTaskManager.getTaskInfo(taskId).taskStatus().state()).isEqualTo(TaskState.FINISHED));
        }
    }

    @Test
    @Timeout(30)
    public void testAbortedAttemptWithDeduplicatingBufferFinishesAfterRetry()
            throws Exception
    {
        StageId stageId = new StageId("local_exchange_retry_" + querySequence.incrementAndGet(), 1);
        TaskId attempt0 = new TaskId(stageId, 0, 0);
        TaskId attempt1 = new TaskId(stageId, 0, 1);

        DirectExchangeBuffer dedupBuffer = new DeduplicatingDirectExchangeBuffer(
                scheduler,
                DataSize.of(1, Unit.MEGABYTE),
                RetryPolicy.QUERY,
                exchangeManagerRegistry,
                Optional.empty(),
                new QueryId(stageId.queryId().id()),
                Span.getInvalid(),
                createRandomExchangeId());

        AtomicReference<Throwable> attempt0Failure = new AtomicReference<>();
        try (DirectExchangeClient client = createClient(
                failingHttpClient,
                dedupBuffer,
                MAX_RESPONSE_SIZE,
                MAX_RESPONSE_CONTENT_LENGTH,
                true,
                (taskId, cause) -> {
                    if (taskId.equals(attempt0)) {
                        attempt0Failure.set(cause);
                    }
                },
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"))) {
            // Start attempt 0 with a partitioned buffer and no splits so the local read parks in ClientBuffer
            startLocalTask(attempt0, ImmutableSet.of(), false);
            client.addLocation(attempt0, taskLocation(attempt0), nodeInfo.getInstanceId());

            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(getOnlyElement(client.getPageBufferClientStatuses()).getState()).isEqualTo("running"));

            // Aborting a task with an initialized PartitionedOutputBuffer does not wake pending reads;
            // the producer task state listener fails the local client cleanly.
            sqlTaskManager.abortTask(attempt0);

            startLocalTask(attempt1, ImmutableSet.of(SPLIT), true);
            client.addLocation(attempt1, taskLocation(attempt1), nodeInfo.getInstanceId());
            client.noMoreLocations();

            int pagesReceived = drainPages(client, null);
            assertThat(pagesReceived).isEqualTo(1);
            assertThat(client.isFinished()).isTrue();
            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () -> {
                assertThat(attempt0Failure.get()).isNotNull();
                assertThatTrinoException(attempt0Failure.get()).hasErrorCode(REMOTE_TASK_FAILED);
            });
        }
    }

    @Test
    @Timeout(30)
    public void testTokenMismatchOnDestroyedBufferCompletesCleanly()
            throws Exception
    {
        TaskId taskId = nextTaskId();
        AtomicReference<Throwable> reportedFailure = new AtomicReference<>();
        // Disable explicit ack and hold consumer buffer full after page 0 so producer remains at token 0
        DirectExchangeBuffer smallBuffer = new StreamingDirectExchangeBuffer(scheduler, DataSize.ofBytes(1));

        try (DirectExchangeClient client = createClient(
                failingHttpClient,
                smallBuffer,
                MAX_RESPONSE_SIZE,
                MAX_RESPONSE_CONTENT_LENGTH,
                false,
                (_, cause) -> reportedFailure.set(cause),
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"))) {
            client.addLocation(taskId, taskLocation(taskId), nodeInfo.getInstanceId());
            client.noMoreLocations();
            startLocalTask(taskId, ImmutableSet.of(SPLIT), false);

            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(client.getStatus().getBufferedPages()).isEqualTo(1));

            // Destroying the producer buffer before token 1 is acknowledged causes the next request for
            // token 1 to receive bufferComplete=true carrying old token 0.
            sqlTaskManager.destroyTaskResults(taskId, BUFFER_0);

            int pagesReceived = drainPages(client, null);
            assertThat(pagesReceived).isEqualTo(1);
            assertThat(client.isFinished()).isTrue();
            assertThat(reportedFailure.get()).isNull();
        }
    }

    @Test
    @Timeout(30)
    public void testRunningProducerSurvivesReadTimeoutAndDeliversPageOnce()
            throws Exception
    {
        TaskId taskId = nextTaskId();
        try (DirectExchangeClient client = createClient(failingHttpClient, (_, _) -> {})) {
            // Keep producer RUNNING with no splits so the initial local read hits the 1-2 s timeout
            startLocalTask(taskId, ImmutableSet.of(), false);
            SqlTask producerTask = sqlTaskManager.getAllTasks().stream()
                    .filter(task -> task.getTaskId().equals(taskId))
                    .findFirst()
                    .orElseThrow();
            Instant heartbeatAfterStart = producerTask.lastHeartbeat();
            client.addLocation(taskId, taskLocation(taskId), nodeInfo.getInstanceId());
            LocalPageBufferClient localClient = (LocalPageBufferClient) getOnlyElement(client.getAllClients().values());

            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () -> {
                assertThat(localClient.getCompletedFetches()).isGreaterThanOrEqualTo(1);
                assertThat(localClient.getStatus().getState()).isEqualTo("running");
            });
            // Local buffer read timeouts must not advance the producer task's coordinator heartbeat
            assertThat(producerTask.lastHeartbeat()).isEqualTo(heartbeatAfterStart);
            assertThat(client.getStatus().getBufferedPages()).isZero();
            assertThat(getOnlyElement(sqlTaskManager.getTaskInfo(taskId).outputBuffers().pipelinedBufferStates().orElseThrow()).pagesSent()).isZero();

            // Delivering a split after the timeout must deliver the page exactly once at token 0 without advancing heartbeat
            startLocalTask(taskId, ImmutableSet.of(SPLIT), true);
            Instant heartbeatAfterSplitUpdate = producerTask.lastHeartbeat();
            client.noMoreLocations();

            int pagesReceived = drainPages(client, null);
            assertThat(pagesReceived).isEqualTo(1);
            assertThat(producerTask.lastHeartbeat()).isEqualTo(heartbeatAfterSplitUpdate);
            assertThat(client.isFinished()).isTrue();
            PageBufferClientStatus clientStatus = getOnlyElement(client.getPageBufferClientStatuses());
            assertThat(clientStatus.getPagesReceived()).isEqualTo(1);
            assertThat(clientStatus.getRowsReceived()).isEqualTo(1);
            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(sqlTaskManager.getTaskInfo(taskId).taskStatus().state()).isEqualTo(TaskState.FINISHED));
        }
    }

    @Test
    @Timeout(30)
    public void testDeduplicatingBufferCompactsOversizedLocalSlices()
            throws Exception
    {
        TaskId taskId = nextTaskId();
        // Each 1000-byte slice sits in a 1350-byte backing array (~1.35x, similar to PageSerializer's 1.2x+ estimate):
        // two uncompacted slices exceed 2200 B, whereas compacted exact-size slices fit without needing an exchange manager.
        Slice slice1 = Slices.allocate(1350).slice(0, 1000);
        Slice slice2 = Slices.allocate(1350).slice(0, 1000);

        try (DeduplicatingDirectExchangeBuffer buffer = new DeduplicatingDirectExchangeBuffer(
                scheduler,
                DataSize.ofBytes(2200),
                RetryPolicy.QUERY,
                exchangeManagerRegistry,
                Optional.empty(),
                new QueryId(taskId.queryId().id()),
                Span.getInvalid(),
                createRandomExchangeId())) {
            buffer.addTask(taskId);
            buffer.addPages(taskId, ImmutableList.of(slice1, slice2));
            buffer.taskFinished(taskId);
            buffer.noMoreTasks();

            buffer.isBlocked().get(10, SECONDS);
            Slice out1 = buffer.pollPage();
            Slice out2 = buffer.pollPage();
            assertThat(out1).isNotNull();
            assertThat(out2).isNotNull();
            assertThat(out1.length()).isEqualTo(1000);
            assertThat(out1.byteArray().length).isEqualTo(1000);
            assertThat(out2.length()).isEqualTo(1000);
            assertThat(out2.byteArray().length).isEqualTo(1000);
            assertThat(buffer.pollPage()).isNull();
            assertThat(buffer.getSpilledPageCount()).isZero();
            assertThat(buffer.isFinished()).isTrue();
        }
    }

    @Test
    @Timeout(30)
    public void testReadFromRecreatedProducerFails()
    {
        TaskId taskId = nextTaskId();
        AtomicReference<Throwable> reportedFailure = new AtomicReference<>();
        try (TaskManagementExecutor evictingTaskManagementExecutor = new TaskManagementExecutor();
                SqlTaskManager evictingTaskManager = createSqlTaskManager(evictingTaskManagementExecutor, new TaskManagerConfig().setInfoMaxAge(new Duration(1, MILLISECONDS)))) {
            evictingTaskManager.start();
            try (DirectExchangeClient client = createClient(
                    evictingTaskManager,
                    failingHttpClient,
                    new StreamingDirectExchangeBuffer(scheduler, DataSize.ofBytes(1)),
                    MAX_RESPONSE_SIZE,
                    MAX_RESPONSE_CONTENT_LENGTH,
                    true,
                    (_, cause) -> reportedFailure.set(cause),
                    new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"))) {
                startLocalTask(evictingTaskManager, taskId, ImmutableSet.of(SPLIT), false);
                client.addLocation(taskId, taskLocation(taskId), nodeInfo.getInstanceId());
                client.noMoreLocations();
                assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                        assertThat(client.getStatus().getBufferedPages()).isEqualTo(1));

                // An evicted producer is created again, empty and with a new instance ID, by the next read
                evictingTaskManager.cancelTask(taskId);
                assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                        assertThat(evictingTaskManager.getAllTaskInfo()).isEmpty());
                assertThat(reportedFailure.get()).isNull();
                assertThat(client.pollPage()).isNotNull();

                assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () -> {
                    assertThat(reportedFailure.get()).isNotNull();
                    assertThatTrinoException(reportedFailure.get()).hasErrorCode(REMOTE_TASK_MISMATCH);
                });
            }
            evictingTaskManager.cancelTask(taskId);
        }
    }

    @Test
    @Timeout(30)
    public void testConcurrentProducerFailureAndPageDeliveryWithDeduplicatingBuffer()
            throws Exception
    {
        ExecutorService multiCallbackExecutor = Executors.newFixedThreadPool(4, daemonThreadsNamed(getClass().getSimpleName() + "-race-cb-%s"));
        ExecutorService producerExecutor = Executors.newFixedThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-race-prod-%s"));
        try {
            for (int iteration = 0; iteration < 20; iteration++) {
                StageId stageId = new StageId("local_exchange_fail_race_" + querySequence.incrementAndGet(), 1);
                TaskId attempt0 = new TaskId(stageId, 0, 0);
                TaskId attempt1 = new TaskId(stageId, 0, 1);

                DirectExchangeBuffer dedupBuffer = new DeduplicatingDirectExchangeBuffer(
                        scheduler,
                        DataSize.of(1, Unit.MEGABYTE),
                        RetryPolicy.QUERY,
                        exchangeManagerRegistry,
                        Optional.empty(),
                        new QueryId(stageId.queryId().id()),
                        Span.getInvalid(),
                        createRandomExchangeId());

                try (DirectExchangeClient client = createClient(
                        sqlTaskManager,
                        failingHttpClient,
                        dedupBuffer,
                        MAX_RESPONSE_SIZE,
                        MAX_RESPONSE_CONTENT_LENGTH,
                        true,
                        multiCallbackExecutor,
                        (_, _) -> {},
                        new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"))) {
                    startLocalTask(attempt0, ImmutableSet.of(), false);
                    client.addLocation(attempt0, taskLocation(attempt0), nodeInfo.getInstanceId());

                    CountDownLatch startGate = new CountDownLatch(1);
                    Future<?> enqueueFuture = producerExecutor.submit(() -> {
                        awaitLatch(startGate);
                        for (int seq = 0; seq < 20; seq++) {
                            ScheduledSplit split = new ScheduledSplit(seq, TABLE_SCAN_NODE_ID, SPLIT.split());
                            startLocalTask(attempt0, ImmutableSet.of(split), false);
                        }
                    });
                    Future<?> failFuture = producerExecutor.submit(() -> {
                        awaitLatch(startGate);
                        sqlTaskManager.failTask(attempt0, new RuntimeException("concurrent producer failure"));
                    });
                    startGate.countDown();
                    enqueueFuture.get(10, SECONDS);
                    failFuture.get(10, SECONDS);

                    Set<ScheduledSplit> attempt1Splits = createSplits(5);
                    startLocalTask(attempt1, attempt1Splits, true);
                    client.addLocation(attempt1, taskLocation(attempt1), nodeInfo.getInstanceId());
                    client.noMoreLocations();

                    int rowsReceived = drainRows(client);
                    assertThat(rowsReceived).isEqualTo(5);
                    assertThat(client.isFinished()).isTrue();
                    assertThat(client.getStatus().getSuccessfulRequestsCount()).isZero();
                }
            }
        }
        finally {
            producerExecutor.shutdownNow();
            multiCallbackExecutor.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    public void testHighConcurrencyBackpressureAndMultiConsumerStress()
            throws Exception
    {
        int producerCount = 16;
        int splitsPerProducer = 40;
        int consumerCount = 4;
        int expectedRows = producerCount * splitsPerProducer;

        ExecutorService multiCallbackExecutor = Executors.newFixedThreadPool(4, daemonThreadsNamed(getClass().getSimpleName() + "-stress-cb-%s"));
        ExecutorService producerExecutor = Executors.newFixedThreadPool(producerCount, daemonThreadsNamed(getClass().getSimpleName() + "-stress-prod-%s"));
        ExecutorService consumerExecutor = Executors.newFixedThreadPool(consumerCount, daemonThreadsNamed(getClass().getSimpleName() + "-stress-cons-%s"));
        // Tiny consumer buffer forces continuous backpressure and client re-queuing
        DirectExchangeBuffer smallBuffer = new StreamingDirectExchangeBuffer(scheduler, DataSize.ofBytes(128));
        try (DirectExchangeClient client = createClient(
                sqlTaskManager,
                failingHttpClient,
                smallBuffer,
                MAX_RESPONSE_SIZE,
                MAX_RESPONSE_CONTENT_LENGTH,
                true,
                multiCallbackExecutor,
                (_, _) -> {},
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"),
                2)) {
            StageId stageId = new StageId("local_exchange_stress_" + querySequence.incrementAndGet(), 1);
            List<TaskId> taskIds = new ArrayList<>(producerCount);
            for (int p = 0; p < producerCount; p++) {
                TaskId taskId = new TaskId(stageId, p, 0);
                taskIds.add(taskId);
                client.addLocation(taskId, taskLocation(taskId), nodeInfo.getInstanceId());
            }
            client.noMoreLocations();

            CountDownLatch startGate = new CountDownLatch(1);
            List<Future<?>> producerFutures = new ArrayList<>(producerCount);
            for (int p = 0; p < producerCount; p++) {
                TaskId taskId = taskIds.get(p);
                int producerIndex = p;
                producerFutures.add(producerExecutor.submit(() -> {
                    awaitLatch(startGate);
                    for (int seq = 0; seq < splitsPerProducer; seq++) {
                        boolean last = seq == splitsPerProducer - 1;
                        ScheduledSplit split = new ScheduledSplit(seq, TABLE_SCAN_NODE_ID, SPLIT.split());
                        startLocalTask(taskId, ImmutableSet.of(split), last);
                        if ((seq + producerIndex) % 8 == 0) {
                            try {
                                Thread.sleep(2);
                            }
                            catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RuntimeException(e);
                            }
                        }
                    }
                }));
            }

            AtomicLong totalRows = new AtomicLong();
            AtomicLong totalPages = new AtomicLong();
            List<Future<?>> consumerFutures = new ArrayList<>(consumerCount);
            for (int c = 0; c < consumerCount; c++) {
                consumerFutures.add(consumerExecutor.submit(() -> {
                    ListenableFuture<Void> blocked = null;
                    while (!client.isFinished()) {
                        Slice page = client.pollPage();
                        if (page != null) {
                            totalPages.incrementAndGet();
                            totalRows.addAndGet(PagesSerdeUtil.getSerializedPagePositionCount(page));
                        }
                        else {
                            if (blocked == null || blocked.isDone()) {
                                blocked = client.isBlocked();
                            }
                            try {
                                blocked.get(10, SECONDS);
                            }
                            catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        }
                    }
                }));
            }

            startGate.countDown();
            for (Future<?> f : producerFutures) {
                f.get(20, SECONDS);
            }
            for (Future<?> f : consumerFutures) {
                f.get(20, SECONDS);
            }

            assertThat(client.isFinished()).isTrue();
            assertThat(totalRows.get()).isEqualTo(expectedRows);
            assertThat(totalPages.get()).isGreaterThanOrEqualTo(producerCount);
            assertThat(client.getStatus().getSuccessfulRequestsCount()).isZero();
        }
        finally {
            consumerExecutor.shutdownNow();
            producerExecutor.shutdownNow();
            multiCallbackExecutor.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    public void testConcurrentCloseDuringActiveLocalTraffic()
            throws Exception
    {
        int producerCount = 8;
        ExecutorService multiCallbackExecutor = Executors.newFixedThreadPool(4, daemonThreadsNamed(getClass().getSimpleName() + "-close-cb-%s"));
        ExecutorService producerExecutor = Executors.newFixedThreadPool(producerCount, daemonThreadsNamed(getClass().getSimpleName() + "-close-prod-%s"));
        try {
            for (int iteration = 0; iteration < 15; iteration++) {
                DirectExchangeClient client = createClient(
                        sqlTaskManager,
                        failingHttpClient,
                        new StreamingDirectExchangeBuffer(scheduler, DataSize.ofBytes(256)),
                        MAX_RESPONSE_SIZE,
                        MAX_RESPONSE_CONTENT_LENGTH,
                        true,
                        multiCallbackExecutor,
                        (_, _) -> {},
                        new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"));
                StageId stageId = new StageId("local_exchange_close_race_" + querySequence.incrementAndGet(), 1);
                List<TaskId> taskIds = new ArrayList<>(producerCount);
                for (int p = 0; p < producerCount; p++) {
                    TaskId taskId = new TaskId(stageId, p, 0);
                    taskIds.add(taskId);
                    client.addLocation(taskId, taskLocation(taskId), nodeInfo.getInstanceId());
                }
                client.noMoreLocations();

                CountDownLatch startGate = new CountDownLatch(1);
                List<Future<?>> producerFutures = new ArrayList<>(producerCount);
                for (TaskId taskId : taskIds) {
                    producerFutures.add(producerExecutor.submit(() -> {
                        awaitLatch(startGate);
                        for (int seq = 0; seq < 20; seq++) {
                            ScheduledSplit split = new ScheduledSplit(seq, TABLE_SCAN_NODE_ID, SPLIT.split());
                            startLocalTask(taskId, ImmutableSet.of(split), seq == 19);
                        }
                    }));
                }

                startGate.countDown();
                Thread.sleep(2);
                client.close();
                for (Future<?> f : producerFutures) {
                    f.get(10, SECONDS);
                }

                assertThat(client.isFinished()).isTrue();
                assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () -> {
                    for (TaskId taskId : taskIds) {
                        assertThat(getOnlyElement(sqlTaskManager.getTaskInfo(taskId).outputBuffers().pipelinedBufferStates().orElseThrow()).finished()).isTrue();
                        assertThat(sqlTaskManager.getTaskInfo(taskId).outputBuffers().totalBufferedPages()).isZero();
                    }
                });
            }
        }
        finally {
            producerExecutor.shutdownNow();
            multiCallbackExecutor.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    public void testScheduleAndCallbackErrorsDoNotStall()
    {
        // 1. Error thrown by ClientCallback.addPages must propagate to clientFailed instead of stalling
        TaskId errorTaskId = nextTaskId();
        AtomicReference<Throwable> errorFailure = new AtomicReference<>();
        AssertionError boom = new AssertionError("boom");
        LocalPageBufferClient errorClient = new LocalPageBufferClient(
                sqlTaskManager,
                errorTaskId,
                taskLocation(errorTaskId),
                MAX_RESPONSE_SIZE,
                MAX_RESPONSE_CONTENT_LENGTH,
                true,
                new PullPageBufferClient.ClientCallback()
                {
                    @Override
                    public boolean addPages(PageBufferClient client, List<Slice> pages)
                    {
                        throw boom;
                    }

                    @Override
                    public void requestComplete(PullPageBufferClient client) {}

                    @Override
                    public void clientFinished(PageBufferClient client) {}

                    @Override
                    public void clientFailed(PageBufferClient client, Throwable cause)
                    {
                        errorFailure.set(cause);
                    }
                },
                scheduler,
                callbackExecutor);
        try {
            startLocalTask(errorTaskId, ImmutableSet.of(SPLIT), true);
            errorClient.scheduleRequest();
            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(errorFailure.get()).isSameAs(boom));
        }
        finally {
            errorClient.close();
        }

        // 2. Failure during addTimeout (e.g. shut-down scheduler) must cancel the raw future and fail asynchronously
        TaskId timeoutFailTaskId = nextTaskId();
        ScheduledExecutorService shutdownScheduler = newScheduledThreadPool(1, daemonThreadsNamed(getClass().getSimpleName() + "-shutdown-%s"));
        shutdownScheduler.shutdownNow();
        AtomicReference<Throwable> timeoutSetupFailure = new AtomicReference<>();
        LocalPageBufferClient timeoutFailClient = new LocalPageBufferClient(
                sqlTaskManager,
                timeoutFailTaskId,
                taskLocation(timeoutFailTaskId),
                MAX_RESPONSE_SIZE,
                MAX_RESPONSE_CONTENT_LENGTH,
                true,
                recordingFailureCallback(timeoutSetupFailure),
                shutdownScheduler,
                callbackExecutor);
        try {
            startLocalTask(timeoutFailTaskId, ImmutableSet.of(), false);
            timeoutFailClient.scheduleRequest();
            assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () ->
                    assertThat(timeoutSetupFailure.get()).isInstanceOf(RejectedExecutionException.class));
            assertThat(timeoutFailClient.getStatus().getState()).isEqualTo("queued");
        }
        finally {
            timeoutFailClient.close();
        }

        // 3. Exception thrown by SqlTaskManager (e.g. SERVER_SHUTTING_DOWN) must not escape scheduleRequest
        try (TaskManagementExecutor closedTaskManagementExecutor = new TaskManagementExecutor();
                SqlTaskManager closedTaskManager = createSqlTaskManager(closedTaskManagementExecutor, new TaskManagerConfig())) {
            closedTaskManager.close();
            TaskId shutdownTaskId = nextTaskId();
            AtomicReference<Throwable> shutdownFailure = new AtomicReference<>();
            LocalPageBufferClient shutdownClient = new LocalPageBufferClient(
                    closedTaskManager,
                    shutdownTaskId,
                    taskLocation(shutdownTaskId),
                    MAX_RESPONSE_SIZE,
                    MAX_RESPONSE_CONTENT_LENGTH,
                    true,
                    recordingFailureCallback(shutdownFailure),
                    scheduler,
                    callbackExecutor);
            try {
                shutdownClient.scheduleRequest();
                assertEventually(ASSERT_EVENTUALLY_TIMEOUT, () -> {
                    assertThat(shutdownFailure.get()).isInstanceOf(UncheckedExecutionException.class);
                    assertThatTrinoException(shutdownFailure.get().getCause()).hasErrorCode(SERVER_SHUTTING_DOWN);
                });
                assertThat(shutdownClient.getStatus().getState()).isEqualTo("queued");
            }
            finally {
                shutdownClient.close();
            }
        }
    }

    private static PullPageBufferClient.ClientCallback recordingFailureCallback(AtomicReference<Throwable> failure)
    {
        return new PullPageBufferClient.ClientCallback()
        {
            @Override
            public boolean addPages(PageBufferClient client, List<Slice> pages)
            {
                return true;
            }

            @Override
            public void requestComplete(PullPageBufferClient client) {}

            @Override
            public void clientFinished(PageBufferClient client) {}

            @Override
            public void clientFailed(PageBufferClient client, Throwable cause)
            {
                failure.set(cause);
            }
        };
    }

    private static Set<ScheduledSplit> createSplits(int count)
    {
        Set<ScheduledSplit> splits = new HashSet<>(count);
        for (int seq = 0; seq < count; seq++) {
            splits.add(new ScheduledSplit(seq, TABLE_SCAN_NODE_ID, SPLIT.split()));
        }
        return splits;
    }

    private static void awaitLatch(CountDownLatch latch)
    {
        try {
            latch.await(10, SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private static int drainRows(DirectExchangeClient client)
            throws Exception
    {
        int rowsReceived = 0;
        ListenableFuture<Void> blocked = null;
        while (!client.isFinished()) {
            Slice page = client.pollPage();
            if (page != null) {
                rowsReceived += PagesSerdeUtil.getSerializedPagePositionCount(page);
            }
            else {
                if (blocked == null || blocked.isDone()) {
                    blocked = client.isBlocked();
                }
                blocked.get(10, SECONDS);
            }
        }
        return rowsReceived;
    }

    private SqlTaskManager createSqlTaskManager(TaskManagementExecutor taskManagementExecutor, TaskManagerConfig taskManagerConfig)
    {
        NodeMemoryConfig nodeMemoryConfig = new NodeMemoryConfig();
        return new SqlTaskManager(
                new EmbedVersion("testversion"),
                new NoConnectorServicesProvider(),
                createTestingPlanner(),
                Optional.empty(),
                LanguageFunctionProvider.DISABLED,
                new MockLocationFactory(),
                taskExecutor,
                nodeInfo,
                new LocalMemoryManager(nodeMemoryConfig),
                taskManagementExecutor,
                taskManagerConfig,
                nodeMemoryConfig,
                new LocalSpillManager(new NodeSpillConfig()),
                new NodeSpillConfig(),
                new FeaturesConfig(),
                new TieredSpillConfig(),
                new SpillableOutputBufferConfig(),
                Optional.empty(),
                new TestingGcMonitor(),
                noopTracer(),
                exchangeManagerRegistry,
                _ -> immediateFailedFuture(new UnsupportedOperationException()));
    }

    private static int drainPages(DirectExchangeClient client, ListenableFuture<Void> initialBlocked)
            throws Exception
    {
        int pagesReceived = 0;
        ListenableFuture<Void> blocked = initialBlocked;
        while (!client.isFinished()) {
            Slice page = client.pollPage();
            if (page != null) {
                pagesReceived++;
            }
            else {
                if (blocked == null || blocked.isDone()) {
                    blocked = client.isBlocked();
                }
                blocked.get(10, SECONDS);
            }
        }
        return pagesReceived;
    }

    private void startLocalTask(TaskId taskId, Set<ScheduledSplit> splits, boolean noMoreSplits)
    {
        startLocalTask(sqlTaskManager, taskId, splits, noMoreSplits);
    }

    private void startLocalTask(SqlTaskManager taskManager, TaskId taskId, Set<ScheduledSplit> splits, boolean noMoreSplits)
    {
        taskManager.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                taskId,
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, splits, noMoreSplits)),
                Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED)
                        .withBuffer(BUFFER_0, 0)
                        .withNoMoreBufferIds()),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
    }

    private DirectExchangeClient createClient(HttpClient httpClient, TaskFailureListener failureListener)
    {
        return createClient(
                httpClient,
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(1, Unit.MEGABYTE)),
                MAX_RESPONSE_SIZE,
                MAX_RESPONSE_CONTENT_LENGTH,
                true,
                failureListener,
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"));
    }

    private DirectExchangeClient createClient(
            HttpClient httpClient,
            DirectExchangeBuffer buffer,
            DataSize maxResponseSize,
            DataSize maxResponseContentLength,
            boolean acknowledgePages,
            TaskFailureListener failureListener,
            LocalMemoryContext memoryContext)
    {
        return createClient(
                sqlTaskManager,
                httpClient,
                buffer,
                maxResponseSize,
                maxResponseContentLength,
                acknowledgePages,
                failureListener,
                memoryContext);
    }

    private DirectExchangeClient createClient(
            SqlTaskManager taskManager,
            HttpClient httpClient,
            DirectExchangeBuffer buffer,
            DataSize maxResponseSize,
            DataSize maxResponseContentLength,
            boolean acknowledgePages,
            TaskFailureListener failureListener,
            LocalMemoryContext memoryContext)
    {
        return createClient(
                taskManager,
                httpClient,
                buffer,
                maxResponseSize,
                maxResponseContentLength,
                acknowledgePages,
                callbackExecutor,
                failureListener,
                memoryContext,
                1);
    }

    private DirectExchangeClient createClient(
            SqlTaskManager taskManager,
            HttpClient httpClient,
            DirectExchangeBuffer buffer,
            DataSize maxResponseSize,
            DataSize maxResponseContentLength,
            boolean acknowledgePages,
            Executor callbackExecutor,
            TaskFailureListener failureListener,
            LocalMemoryContext memoryContext)
    {
        return createClient(
                taskManager,
                httpClient,
                buffer,
                maxResponseSize,
                maxResponseContentLength,
                acknowledgePages,
                callbackExecutor,
                failureListener,
                memoryContext,
                1);
    }

    private DirectExchangeClient createClient(
            SqlTaskManager taskManager,
            HttpClient httpClient,
            DirectExchangeBuffer buffer,
            DataSize maxResponseSize,
            DataSize maxResponseContentLength,
            boolean acknowledgePages,
            Executor callbackExecutor,
            TaskFailureListener failureListener,
            LocalMemoryContext memoryContext,
            int concurrentRequestMultiplier)
    {
        return new DirectExchangeClient(
                "localhost",
                DataIntegrityVerification.ABORT,
                buffer,
                maxResponseSize,
                maxResponseContentLength,
                concurrentRequestMultiplier,
                new Duration(1, TimeUnit.MINUTES),
                acknowledgePages,
                httpClient,
                scheduler,
                memoryContext,
                callbackExecutor,
                failureListener,
                nodeInfo.getInstanceId(),
                Optional.of(taskManager));
    }

    private TaskId nextTaskId()
    {
        return new TaskId(new StageId("local_exchange_test_" + querySequence.incrementAndGet(), 1), 0, 0);
    }

    private static URI taskLocation(TaskId taskId)
    {
        return URI.create("http://localhost:8080/v1/task/" + taskId + "/results/" + BUFFER_0);
    }

    private static final class NoConnectorServicesProvider
            implements ConnectorServicesProvider
    {
        @Override
        public void loadInitialCatalogs() {}

        @Override
        public void ensureCatalogsLoaded(List<CatalogProperties> catalogs) {}

        @Override
        public PrunableState getPrunableState()
        {
            return PrunableState.empty();
        }

        @Override
        public void pruneCatalogs(PrunableState prunableState, Set<CatalogHandle> catalogsInUse) {}

        @Override
        public ConnectorServices getConnectorServices(CatalogHandle catalogHandle)
        {
            throw new UnsupportedOperationException();
        }
    }
}
