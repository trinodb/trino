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
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.node.NodeInfo;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.DataSize.Unit;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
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
import io.trino.execution.buffer.SpillableOutputBufferConfig;
import io.trino.execution.executor.TaskExecutor;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.QueryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.LanguageFunctionEngineManager;
import io.trino.metadata.LanguageFunctionProvider;
import io.trino.metadata.WorkerLanguageFunctionProvider;
import io.trino.node.InternalNode;
import io.trino.operator.DirectExchangeClient;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.RetryPolicy;
import io.trino.spi.QueryId;
import io.trino.spi.catalog.CatalogProperties;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spiller.LocalSpillManager;
import io.trino.spiller.NodeSpillConfig;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.ProducerBindingId;
import io.trino.sql.planner.runtimeconstraint.ProducerGroupId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import io.trino.util.EmbedVersion;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.execution.SqlTaskManager.STUCK_SPLIT_STACK_TRACE_PREDICATE;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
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
            TaskInfo taskInfo = createTask(sqlTaskManager, taskId, PLAN_FRAGMENT, PipelinedOutputBuffers.createInitial(PARTITIONED).withNoMoreBufferIds());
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
            sqlTaskManager.destroyTaskResults(taskId, OUT);
            TaskInfo info = sqlTaskManager.getTaskInfo(taskId);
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
            TaskInfo taskInfo = createTask(sqlTaskManager, taskId, PLAN_FRAGMENT, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());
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
            TaskInfo taskInfo = createTask(sqlTaskManager, taskId, PLAN_FRAGMENT, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());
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
    public void testLateTaskUpdateDoesNotRegisterLanguageFunctions()
            throws InterruptedException, ExecutionException, TimeoutException
    {
        RecordingLanguageFunctionProvider languageFunctionProvider = new RecordingLanguageFunctionProvider();
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig(), new NodeMemoryConfig(), languageFunctionProvider)) {
            TaskId taskId = newTaskId();
            OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds();

            createTask(sqlTaskManager, taskId, PLAN_FRAGMENT, outputBuffers);
            assertThat(languageFunctionProvider.getRegisteredTasks()).containsExactly(taskId);

            pollTerminatingTaskInfoUntilDone(sqlTaskManager, sqlTaskManager.abortTask(taskId));
            // the functions are unregistered by the onDone callback, which runs asynchronously
            assertEventually(() -> assertThat(languageFunctionProvider.getRegisteredTasks()).isEmpty());

            // a task update arriving after the task completed must not register the functions again, as nothing would unregister them
            updateTask(sqlTaskManager, taskId, PLAN_FRAGMENT, outputBuffers);
            assertThat(languageFunctionProvider.getRegisteredTasks()).isEmpty();
            assertThat(languageFunctionProvider.getRegistrations()).containsExactly(taskId);
        }
    }

    @Test
    public void testFailedTaskExecutionCreationUnregistersLanguageFunctions()
            throws InterruptedException, ExecutionException, TimeoutException
    {
        RecordingLanguageFunctionProvider languageFunctionProvider = new RecordingLanguageFunctionProvider();
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig(), new NodeMemoryConfig(), languageFunctionProvider)) {
            TaskId taskId = newTaskId();
            OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds();

            TaskInfo taskInfo = createTask(sqlTaskManager, taskId, createUnplannableFragment(), outputBuffers);
            assertThat(languageFunctionProvider.getRegistrations()).containsExactly(taskId);

            taskInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, taskInfo);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FAILED);
            // the functions are unregistered by the onDone callback, which runs asynchronously
            assertEventually(() -> assertThat(languageFunctionProvider.getRegisteredTasks()).isEmpty());
        }
    }

    @Test
    public void testRemoveOldTasks()
            throws InterruptedException, ExecutionException, TimeoutException
    {
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig().setInfoMaxAge(new Duration(5, TimeUnit.MILLISECONDS)))) {
            TaskId taskId = newTaskId();

            TaskInfo taskInfo = createTask(sqlTaskManager, taskId, PLAN_FRAGMENT, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);

            taskInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, sqlTaskManager.cancelTask(taskId));
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.CANCELED);

            taskInfo = sqlTaskManager.getTaskInfo(taskId);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.CANCELED);

            // a finished task keeps its contribution for the coordinator, which never fetches it here, until the task is dropped
            TaskId finishedTaskId = newTaskId();
            createTask(sqlTaskManager, finishedTaskId, ImmutableSet.of(SPLIT), PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());
            QueryContext queryContext = sqlTaskManager.getQueryContext(finishedTaskId.queryId());
            SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
            builder.insert(new long[] {11}, 1);
            PartitionedBloomPayload contribution = PartitionedBloomPayload.ofPartition(1, ImmutableList.of(BIGINT), 0, builder.build());
            assertThat(queryContext.getTaskContextByTaskId(finishedTaskId).getRuntimeConstraintManager()
                    .addContribution(new ProducerGroupId("join"), new ProducerBindingId("join"), contribution, OptionalLong.empty()))
                    .isTrue();
            sqlTaskManager.destroyTaskResults(finishedTaskId, OUT);
            assertEventually(() -> assertThat(sqlTaskManager.getTaskInfo(finishedTaskId).taskStatus().state()).isEqualTo(TaskState.FINISHED));
            assertThat(queryContext.getUserMemoryReservation()).isGreaterThanOrEqualTo(contribution.getRetainedSizeInBytes());

            Thread.sleep(100);
            sqlTaskManager.removeOldTasks();

            for (TaskInfo info : sqlTaskManager.getAllTaskInfo()) {
                assertThat(info.taskStatus().taskId())
                        .isNotIn(taskId, finishedTaskId);
            }
            assertThat(queryContext.getUserMemoryReservation()).isZero();
        }
    }

    @Test
    public void testSessionPropertyMemoryLimitOverride()
    {
        NodeMemoryConfig memoryConfig = new NodeMemoryConfig()
                .setMaxQueryMemoryPerNode("3B");

        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig(), memoryConfig, createLanguageFunctionProvider())) {
            TaskId reduceLimitsId = new TaskId(new StageId("q1", 0), 1, 0);
            TaskId increaseLimitsId = new TaskId(new StageId("q2", 0), 1, 0);

            QueryContext reducesLimitsContext = sqlTaskManager.getQueryContext(reduceLimitsId.queryId());
            QueryContext attemptsIncreaseContext = sqlTaskManager.getQueryContext(increaseLimitsId.queryId());

            // not initialized with a task update yet
            assertThat(reducesLimitsContext.isMemoryLimitsInitialized()).isFalse();
            assertThat(reducesLimitsContext.getMaxUserMemory()).isEqualTo(memoryConfig.getMaxQueryMemoryPerNode().toBytes());

            assertThat(attemptsIncreaseContext.isMemoryLimitsInitialized()).isFalse();
            assertThat(attemptsIncreaseContext.getMaxUserMemory()).isEqualTo(memoryConfig.getMaxQueryMemoryPerNode().toBytes());

            // an update without the session does not initialize the limits
            sqlTaskManager.updateTask(
                    Optional.empty(),
                    new TaskId(new StageId("q1", 0), 2, 0),
                    ImmutableList.of(),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty(),
                    false,
                    ImmutableList.of(),
                    Optional.empty(),
                    0,
                    false);
            assertThat(reducesLimitsContext.isMemoryLimitsInitialized()).isFalse();

            // memory limits reduced by session properties
            sqlTaskManager.updateTask(
                    Optional.of(new TaskInitialization(
                            testSessionBuilder()
                                    .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "1B")
                                    .build(),
                            Span.getInvalid(),
                            PLAN_FRAGMENT,
                            ImmutableMap.of())),
                    reduceLimitsId,
                    ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                    Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds()),
                    ImmutableMap.of(),
                    Optional.empty(),
                    false,
                    ImmutableList.of(),
                    Optional.empty(),
                    0,
                    false);
            assertThat(reducesLimitsContext.isMemoryLimitsInitialized()).isTrue();
            assertThat(reducesLimitsContext.getMaxUserMemory()).isEqualTo(1);

            // memory limits not increased by session properties
            sqlTaskManager.updateTask(
                    Optional.of(new TaskInitialization(
                            testSessionBuilder()
                                    .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "10B")
                                    .build(),
                            Span.getInvalid(),
                            PLAN_FRAGMENT,
                            ImmutableMap.of())),
                    increaseLimitsId,
                    ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                    Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds()),
                    ImmutableMap.of(),
                    Optional.empty(),
                    false,
                    ImmutableList.of(),
                    Optional.empty(),
                    0,
                    false);
            assertThat(attemptsIncreaseContext.isMemoryLimitsInitialized()).isTrue();
            assertThat(attemptsIncreaseContext.getMaxUserMemory()).isEqualTo(memoryConfig.getMaxQueryMemoryPerNode().toBytes());
        }
    }

    private SqlTaskManager createSqlTaskManager(TaskManagerConfig config)
    {
        return createSqlTaskManager(config, new NodeMemoryConfig(), createLanguageFunctionProvider());
    }

    private SqlTaskManager createSqlTaskManager(TaskManagerConfig taskManagerConfig, NodeMemoryConfig nodeMemoryConfig, LanguageFunctionProvider languageFunctionProvider)
    {
        return new SqlTaskManager(
                new EmbedVersion("testversion"),
                new NoConnectorServicesProvider(),
                createTestingPlanner(),
                Optional.empty(),
                languageFunctionProvider,
                new MockLocationFactory(),
                taskExecutor,
                new NodeInfo("test"),
                new LocalMemoryManager(nodeMemoryConfig),
                taskManagementExecutor,
                taskManagerConfig,
                nodeMemoryConfig,
                new LocalSpillManager(new NodeSpillConfig()),
                new NodeSpillConfig(),
                false,
                new SpillableOutputBufferConfig(),
                Optional.empty(),
                new TestingGcMonitor(),
                noopTracer(),
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                _ -> immediateFailedFuture(new UnsupportedOperationException()),
                STUCK_SPLIT_STACK_TRACE_PREDICATE);
    }

    private TaskInfo createTask(SqlTaskManager sqlTaskManager, TaskId taskId, Set<ScheduledSplit> splits, OutputBuffers outputBuffers)
    {
        return sqlTaskManager.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                taskId,
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, splits, true)),
                Optional.of(outputBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
    }

    private TaskInfo createTask(SqlTaskManager sqlTaskManager, TaskId taskId, PlanFragment fragment, OutputBuffers outputBuffers)
    {
        sqlTaskManager.getQueryContext(taskId.queryId())
                .addTaskContext(new TaskStateMachine(taskId, directExecutor()), ImmutableMap.of(), testSessionBuilder().build(), () -> {}, false, false);
        return updateTask(sqlTaskManager, taskId, fragment, outputBuffers);
    }

    private static TaskInfo updateTask(SqlTaskManager sqlTaskManager, TaskId taskId, PlanFragment fragment, OutputBuffers outputBuffers)
    {
        return sqlTaskManager.updateTask(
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

    private static WorkerLanguageFunctionProvider createLanguageFunctionProvider()
    {
        return new WorkerLanguageFunctionProvider(new LanguageFunctionEngineManager(), PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getTypeManager());
    }

    private static PlanFragment createUnplannableFragment()
    {
        // offset is rewritten before fragmentation, so local planning does not support it
        return new PlanFragment(
                PLAN_FRAGMENT.getId(),
                new OffsetNode(new PlanNodeId("offset"), PLAN_FRAGMENT.getRoot(), 1),
                PLAN_FRAGMENT.getSymbols(),
                PLAN_FRAGMENT.getPartitioning(),
                PLAN_FRAGMENT.getPartitionCount(),
                PLAN_FRAGMENT.getPartitionedSources(),
                PLAN_FRAGMENT.getOutputPartitioningScheme(),
                PLAN_FRAGMENT.getOutputSkewedBucketCount(),
                PLAN_FRAGMENT.getStatsAndCosts(),
                PLAN_FRAGMENT.getActiveCatalogs(),
                PLAN_FRAGMENT.getLanguageFunctions());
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

        @Override
        public URI createLocalRuntimeConstraintPayloadLocation(QueryId queryId, RuntimeConstraintId constraintId, long version)
        {
            return URI.create("http://fake.invalid/runtimeconstraint/" + queryId + "/" + constraintId + "/" + version);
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

    private static class RecordingLanguageFunctionProvider
            implements LanguageFunctionProvider
    {
        private final List<TaskId> registrations = new CopyOnWriteArrayList<>();
        private final Set<TaskId> registeredTasks = ConcurrentHashMap.newKeySet();

        @Override
        public ScalarFunctionImplementation specialize(FunctionId functionId, InvocationConvention invocationConvention, FunctionManager functionManager)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void registerTask(TaskId taskId, Map<FunctionId, LanguageFunctionData> languageFunctions)
        {
            registrations.add(taskId);
            registeredTasks.add(taskId);
        }

        @Override
        public void unregisterTask(TaskId taskId)
        {
            registeredTasks.remove(taskId);
        }

        public List<TaskId> getRegistrations()
        {
            return ImmutableList.copyOf(registrations);
        }

        public Set<TaskId> getRegisteredTasks()
        {
            return ImmutableSet.copyOf(registeredTasks);
        }
    }

    private TaskId newTaskId()
    {
        return new TaskId(new StageId("query" + sequence.incrementAndGet(), 0), 1, 0);
    }
}
