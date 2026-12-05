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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.concurrent.BoundedExecutor;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.node.NodeInfo;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.DataSize.Unit;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.FeaturesConfig;
import io.trino.connector.CatalogHandle;
import io.trino.connector.ConnectorServices;
import io.trino.connector.ConnectorServicesProvider;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.TaskExecutor;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.QueryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.LanguageFunctionEngineManager;
import io.trino.metadata.SessionPropertyManager;
import io.trino.metadata.WorkerLanguageFunctionProvider;
import io.trino.node.InternalNode;
import io.trino.operator.DirectExchangeClient;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.RetryPolicy;
import io.trino.server.PagesInputStreamFactory;
import io.trino.server.StartupStatus;
import io.trino.server.TaskResource;
import io.trino.spi.QueryId;
import io.trino.spi.catalog.CatalogProperties;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spiller.LocalSpillManager;
import io.trino.spiller.NodeSpillConfig;
import io.trino.util.EmbedVersion;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.spi.StandardErrorCode.ABANDONED_TASK;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public abstract class BaseTestSqlTaskManager
{
    public static final OutputBufferId OUT = new OutputBufferId(0);
    private final AtomicInteger sequence = new AtomicInteger();

    private TaskExecutor taskExecutor;
    private TaskManagementExecutor taskManagementExecutor;

    protected abstract TaskExecutor createTaskExecutor();

    @BeforeAll
    public void setUp()
    {
        taskExecutor = createTaskExecutor();
        taskExecutor.start();
        taskManagementExecutor = new TaskManagementExecutor();
    }

    @AfterAll
    public void tearDown()
    {
        taskExecutor.stop();
        taskExecutor = null;
        taskManagementExecutor.close();
        taskManagementExecutor = null;
    }

    @Test
    public void testEmptyQuery()
    {
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig())) {
            TaskId taskId = newTaskId();
            TaskInfo taskInfo = createTask(sqlTaskManager, taskId, PipelinedOutputBuffers.createInitial(PARTITIONED).withNoMoreBufferIds());
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);

            taskInfo = sqlTaskManager.getTaskInfo(taskId);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);

            taskInfo = createTask(sqlTaskManager, taskId, ImmutableSet.of(), PipelinedOutputBuffers.createInitial(PARTITIONED).withNoMoreBufferIds());
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);

            taskInfo = sqlTaskManager.getTaskInfo(taskId);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);
        }
    }

    @Test
    @Timeout(30)
    public void testSimpleQuery()
            throws Exception
    {
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig())) {
            TaskId taskId = newTaskId();
            createTask(sqlTaskManager, taskId, ImmutableSet.of(SPLIT), PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());

            TaskInfo taskInfo = sqlTaskManager.getTaskInfo(taskId, TaskStatus.STARTING_VERSION).get();
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FLUSHING);

            BufferResult results = sqlTaskManager.getTaskResults(taskId, OUT, 0, DataSize.of(1, Unit.MEGABYTE)).getResultsFuture().get();
            assertThat(results.bufferComplete()).isFalse();
            assertThat(results.serializedPages()).hasSize(1);
            assertThat(getSerializedPagePositionCount(results.serializedPages().get(0))).isEqualTo(1);

            for (boolean moreResults = true; moreResults; moreResults = !results.bufferComplete()) {
                results = sqlTaskManager.getTaskResults(taskId, OUT, results.token() + results.serializedPages().size(), DataSize.of(1, Unit.MEGABYTE)).getResultsFuture().get();
            }
            assertThat(results.bufferComplete()).isTrue();
            assertThat(results.serializedPages()).isEmpty();

            // complete the task by calling destroy on it
            TaskInfo info = sqlTaskManager.destroyTaskResults(taskId, OUT);
            assertThat(info.outputBuffers().state()).isEqualTo(BufferState.FINISHED);

            taskInfo = sqlTaskManager.getTaskInfo(taskId, taskInfo.taskStatus().version()).get();
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);
            taskInfo = sqlTaskManager.getTaskInfo(taskId);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);
        }
    }

    @Test
    public void testCancel()
            throws InterruptedException, ExecutionException, TimeoutException
    {
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig())) {
            TaskId taskId = newTaskId();
            TaskInfo taskInfo = createTask(sqlTaskManager, taskId, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);
            assertThat(taskInfo.stats().endTime()).isNull();

            taskInfo = sqlTaskManager.getTaskInfo(taskId);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);
            assertThat(taskInfo.stats().endTime()).isNull();

            taskInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, sqlTaskManager.cancelTask(taskId));
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.CANCELED);
            assertThat(taskInfo.stats().endTime()).isNotNull();

            taskInfo = sqlTaskManager.getTaskInfo(taskId);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.CANCELED);
            assertThat(taskInfo.stats().endTime()).isNotNull();
        }
    }

    @Test
    public void testAbort()
            throws InterruptedException, ExecutionException, TimeoutException
    {
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig())) {
            TaskId taskId = newTaskId();
            TaskInfo taskInfo = createTask(sqlTaskManager, taskId, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);
            assertThat(taskInfo.stats().endTime()).isNull();

            taskInfo = sqlTaskManager.getTaskInfo(taskId);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);
            assertThat(taskInfo.stats().endTime()).isNull();

            taskInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, sqlTaskManager.abortTask(taskId));
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.ABORTED);
            assertThat(taskInfo.stats().endTime()).isNotNull();

            taskInfo = sqlTaskManager.getTaskInfo(taskId);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.ABORTED);
            assertThat(taskInfo.stats().endTime()).isNotNull();
        }
    }

    @Test
    @Timeout(30)
    public void testAbortResults()
            throws Exception
    {
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig())) {
            TaskId taskId = newTaskId();
            createTask(sqlTaskManager, taskId, ImmutableSet.of(SPLIT), PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());

            TaskInfo taskInfo = sqlTaskManager.getTaskInfo(taskId, TaskStatus.STARTING_VERSION).get();
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FLUSHING);

            sqlTaskManager.destroyTaskResults(taskId, OUT);

            taskInfo = sqlTaskManager.getTaskInfo(taskId, taskInfo.taskStatus().version()).get();
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);

            taskInfo = sqlTaskManager.getTaskInfo(taskId);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);
        }
    }

    @Test
    public void testRemoveOldTasks()
            throws InterruptedException, ExecutionException, TimeoutException
    {
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig().setInfoMaxAge(new Duration(5, TimeUnit.MILLISECONDS)))) {
            TaskId taskId = newTaskId();

            TaskInfo taskInfo = createTask(sqlTaskManager, taskId, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);

            taskInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, sqlTaskManager.cancelTask(taskId));
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.CANCELED);

            taskInfo = sqlTaskManager.getTaskInfo(taskId);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.CANCELED);

            Thread.sleep(100);
            sqlTaskManager.removeOldTasks();

            for (TaskInfo info : sqlTaskManager.getAllTaskInfo()) {
                assertThat(info.taskStatus().taskId())
                        .isNotEqualTo(taskId);
            }
        }
    }

    @Test
    public void testTerminatedTaskDoesNotRefreshHeartbeat()
            throws InterruptedException, ExecutionException, TimeoutException
    {
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig())) {
            TaskId taskId = newTaskId();
            createTask(sqlTaskManager, taskId, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());

            TaskInfo canceledInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, sqlTaskManager.cancelTask(taskId));
            Instant heartbeatAtCancel = canceledInfo.lastHeartbeat();

            Thread.sleep(20);
            assertThat(sqlTaskManager.getTaskInfo(taskId).lastHeartbeat()).isEqualTo(heartbeatAtCancel);
            sqlTaskManager.getTaskStatus(taskId);
            assertThat(sqlTaskManager.getTaskInfo(taskId).lastHeartbeat()).isEqualTo(heartbeatAtCancel);
        }
    }

    @Test
    @Timeout(30)
    public void testFailAbandonedTasksNotKeptAliveByGetTaskResults()
            throws Exception
    {
        NodeInfo nodeInfo = new NodeInfo("test");
        StartupStatus startupStatus = new StartupStatus();
        startupStatus.startupComplete();
        ExecutorService executorService = newCachedThreadPool(daemonThreadsNamed("test-task-resource-%s"));
        ScheduledExecutorService timeoutExecutor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-task-resource-timeout-%s"));
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig().setClientTimeout(new Duration(50, TimeUnit.MILLISECONDS)))) {
            TaskResource taskResource = new TaskResource(
                    nodeInfo,
                    startupStatus,
                    sqlTaskManager,
                    new SessionPropertyManager(),
                    new PagesInputStreamFactory(new FeaturesConfig()),
                    new BoundedExecutor(executorService, 4),
                    timeoutExecutor,
                    new NoOpFailureInjector());

            TaskId taskId = newTaskId();
            TaskInfo taskInfo = createTask(sqlTaskManager, taskId, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);

            Thread.sleep(80);
            // Downstream HTTP buffer reads (including timeout fallback responses) must not refresh coordinator heartbeat
            CompletableFuture<Response> responseFuture = new CompletableFuture<>();
            AsyncResponse asyncResponse = (AsyncResponse) Proxy.newProxyInstance(
                    AsyncResponse.class.getClassLoader(),
                    new Class<?>[] {AsyncResponse.class},
                    (_, method, args) -> switch (method.getName()) {
                        case "resume" -> {
                            if (args[0] instanceof Throwable throwable) {
                                responseFuture.completeExceptionally(throwable);
                            }
                            else {
                                responseFuture.complete((Response) args[0]);
                            }
                            yield true;
                        }
                        case "isSuspended" -> !responseFuture.isDone();
                        case "isCancelled", "isDone", "cancel", "setTimeout" -> false;
                        default -> null;
                    });
            taskResource.getResults(taskId, OUT, 0, DataSize.of(1, Unit.MEGABYTE), null, asyncResponse);
            Response response = responseFuture.get(10, SECONDS);
            assertThat(response.getStatus()).isEqualTo(Response.Status.NO_CONTENT.getStatusCode());

            sqlTaskManager.failAbandonedTasks();
            TaskInfo failedInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, sqlTaskManager.getTaskInfo(taskId));
            assertThat(failedInfo.taskStatus().state()).isEqualTo(TaskState.FAILED);
            assertThat(failedInfo.taskStatus().failures()).isNotEmpty();
            assertThat(failedInfo.taskStatus().failures().getFirst().errorCode()).isEqualTo(ABANDONED_TASK.toErrorCode());
        }
        finally {
            executorService.shutdownNow();
            timeoutExecutor.shutdownNow();
        }
    }

    @Test
    public void testSessionPropertyMemoryLimitOverride()
    {
        NodeMemoryConfig memoryConfig = new NodeMemoryConfig()
                .setMaxQueryMemoryPerNode("3B");

        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig(), memoryConfig)) {
            TaskId reduceLimitsId = new TaskId(new StageId("q1", 0), 1, 0);
            TaskId increaseLimitsId = new TaskId(new StageId("q2", 0), 1, 0);

            QueryContext reducesLimitsContext = sqlTaskManager.getQueryContext(reduceLimitsId.queryId());
            QueryContext attemptsIncreaseContext = sqlTaskManager.getQueryContext(increaseLimitsId.queryId());

            // not initialized with a task update yet
            assertThat(reducesLimitsContext.isMemoryLimitsInitialized()).isFalse();
            assertThat(reducesLimitsContext.getMaxUserMemory()).isEqualTo(memoryConfig.getMaxQueryMemoryPerNode().toBytes());

            assertThat(attemptsIncreaseContext.isMemoryLimitsInitialized()).isFalse();
            assertThat(attemptsIncreaseContext.getMaxUserMemory()).isEqualTo(memoryConfig.getMaxQueryMemoryPerNode().toBytes());

            // memory limits reduced by session properties
            sqlTaskManager.updateTask(
                    testSessionBuilder()
                            .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "1B")
                            .build(),
                    reduceLimitsId,
                    Span.getInvalid(),
                    Optional.of(PLAN_FRAGMENT),
                    ImmutableMap.of(),
                    ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                    PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds(),
                    ImmutableMap.of(),
                    false);
            assertThat(reducesLimitsContext.isMemoryLimitsInitialized()).isTrue();
            assertThat(reducesLimitsContext.getMaxUserMemory()).isEqualTo(1);

            // memory limits not increased by session properties
            sqlTaskManager.updateTask(
                    testSessionBuilder()
                            .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "10B")
                            .build(),
                    increaseLimitsId,
                    Span.getInvalid(),
                    Optional.of(PLAN_FRAGMENT),
                    ImmutableMap.of(),
                    ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                    PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds(),
                    ImmutableMap.of(),
                    false);
            assertThat(attemptsIncreaseContext.isMemoryLimitsInitialized()).isTrue();
            assertThat(attemptsIncreaseContext.getMaxUserMemory()).isEqualTo(memoryConfig.getMaxQueryMemoryPerNode().toBytes());
        }
    }

    private SqlTaskManager createSqlTaskManager(TaskManagerConfig config)
    {
        return createSqlTaskManager(config, new NodeMemoryConfig());
    }

    private SqlTaskManager createSqlTaskManager(TaskManagerConfig taskManagerConfig, NodeMemoryConfig nodeMemoryConfig)
    {
        return new SqlTaskManager(
                new EmbedVersion("testversion"),
                new NoConnectorServicesProvider(),
                createTestingPlanner(),
                new WorkerLanguageFunctionProvider(new LanguageFunctionEngineManager(), PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getTypeManager()),
                new MockLocationFactory(),
                taskExecutor,
                new NodeInfo("test"),
                new LocalMemoryManager(nodeMemoryConfig),
                taskManagementExecutor,
                taskManagerConfig,
                nodeMemoryConfig,
                new LocalSpillManager(new NodeSpillConfig()),
                new NodeSpillConfig(),
                new TestingGcMonitor(),
                noopTracer(),
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()));
    }

    private TaskInfo createTask(SqlTaskManager sqlTaskManager, TaskId taskId, Set<ScheduledSplit> splits, OutputBuffers outputBuffers)
    {
        return sqlTaskManager.updateTask(
                TEST_SESSION,
                taskId,
                Span.getInvalid(),
                Optional.of(PLAN_FRAGMENT),
                ImmutableMap.of(),
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, splits, true)),
                outputBuffers,
                ImmutableMap.of(),
                false);
    }

    private TaskInfo createTask(SqlTaskManager sqlTaskManager, TaskId taskId, OutputBuffers outputBuffers)
    {
        sqlTaskManager.getQueryContext(taskId.queryId())
                .addTaskContext(new TaskStateMachine(taskId, directExecutor()), ImmutableMap.of(), testSessionBuilder().build(), () -> {}, false, false);
        return sqlTaskManager.updateTask(
                TEST_SESSION,
                taskId,
                Span.getInvalid(),
                Optional.of(PLAN_FRAGMENT),
                ImmutableMap.of(),
                ImmutableList.of(),
                outputBuffers,
                ImmutableMap.of(),
                false);
    }

    private static TaskInfo pollTerminatingTaskInfoUntilDone(SqlTaskManager taskManager, TaskInfo taskInfo)
            throws InterruptedException, ExecutionException, TimeoutException
    {
        assertThat(taskInfo.taskStatus().state().isTerminatingOrDone()).isTrue();
        int attempts = 3;
        while (attempts > 0 && taskInfo.taskStatus().state().isTerminating()) {
            taskInfo = taskManager.getTaskInfo(taskInfo.taskStatus().taskId(), taskInfo.taskStatus().version()).get(5, SECONDS);
            attempts--;
        }
        return taskInfo;
    }

    public static class MockDirectExchangeClientSupplier
            implements DirectExchangeClientSupplier
    {
        @Override
        public DirectExchangeClient get(
                QueryId queryId,
                ExchangeId exchangeId,
                Span parentSpan,
                LocalMemoryContext memoryContext,
                TaskFailureListener taskFailureListener,
                RetryPolicy retryPolicy)
        {
            throw new UnsupportedOperationException();
        }
    }

    public static class MockLocationFactory
            implements LocationFactory
    {
        @Override
        public URI createQueryLocation(QueryId queryId)
        {
            return URI.create("http://fake.invalid/query/" + queryId);
        }

        @Override
        public URI createLocalTaskLocation(TaskId taskId)
        {
            return URI.create("http://fake.invalid/task/" + taskId);
        }

        @Override
        public URI createTaskLocation(InternalNode node, TaskId taskId)
        {
            return URI.create("http://fake.invalid/task/" + node.getNodeIdentifier() + "/" + taskId);
        }

        @Override
        public URI createMemoryInfoLocation(InternalNode node)
        {
            return URI.create("http://fake.invalid/" + node.getNodeIdentifier() + "/memory");
        }
    }

    private static class NoConnectorServicesProvider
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
        public void pruneCatalogs(PrunableState prunableState, Set<CatalogHandle> catalogsInUse)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConnectorServices getConnectorServices(CatalogHandle catalogHandle)
        {
            throw new UnsupportedOperationException();
        }
    }

    private TaskId newTaskId()
    {
        return new TaskId(new StageId("query" + sequence.incrementAndGet(), 0), 1, 0);
    }
}
