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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.node.NodeInfo;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.testing.TestingTicker;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.connector.CatalogHandle;
import io.trino.connector.ConnectorServices;
import io.trino.connector.ConnectorServicesProvider;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.SpillableOutputBufferConfig;
import io.trino.execution.executor.RunningSplitInfo;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.TaskHandle;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.executor.timesharing.MultilevelSplitQueue;
import io.trino.execution.executor.timesharing.TimeSharingTaskExecutor;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.NodeMemoryConfig;
import io.trino.metadata.LanguageFunctionEngineManager;
import io.trino.metadata.WorkerLanguageFunctionProvider;
import io.trino.spi.catalog.CatalogProperties;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorPageSourceProviderFactory;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spiller.LocalSpillManager;
import io.trino.spiller.NodeSpillConfig;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.util.EmbedVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.BaseTestSqlTaskManager.OUT;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.executor.TestingTaskMemory.NO_TASK_MEMORY;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTaskExecutorStuckSplits
{
    public enum ExecutorType
    {
        TIME_SHARING,
        THREAD_PER_DRIVER,
    }

    @ParameterizedTest
    @EnumSource(ExecutorType.class)
    @Timeout(30)
    public void testFailStuckSplitTasks(ExecutorType executorType)
            throws InterruptedException, ExecutionException, TimeoutException
    {
        TestingTicker ticker = new TestingTicker();
        TaskManagementExecutor taskManagementExecutor = new TaskManagementExecutor();
        Duration warningThreshold = new Duration(10, SECONDS);

        TaskId taskId = new TaskId(new StageId("query", 0), 1, 0);

        TaskExecutor taskExecutor = createTaskExecutor(executorType, ticker, warningThreshold);
        TaskHandle taskHandle = taskExecutor.addTask(
                taskId,
                () -> 1.0,
                1,
                new Duration(1, SECONDS),
                OptionalInt.of(1),
                NO_TASK_MEMORY);

        // Here we explicitly enqueue an indefinite running split runner
        MockSplitRunner mockSplitRunner = new MockSplitRunner();
        taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(mockSplitRunner));

        taskExecutor.start();
        try {
            // wait for the task executor to start processing the split
            mockSplitRunner.waitForStart();

            TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                    .setInterruptStuckSplitTasksEnabled(true)
                    .setInterruptStuckSplitTasksDetectionInterval(new Duration(10, SECONDS))
                    .setInterruptStuckSplitTasksWarningThreshold(warningThreshold)
                    .setInterruptStuckSplitTasksTimeout(new Duration(10, SECONDS));

            try (SqlTaskManager sqlTaskManager = createSqlTaskManager(taskManagerConfig, new NodeMemoryConfig(), taskExecutor, taskManagementExecutor, _ -> true)) {
                sqlTaskManager.addStateChangeListener(taskId, state -> {
                    if (state.isTerminatingOrDone() && !taskHandle.isDestroyed()) {
                        taskExecutor.removeTask(taskHandle);
                    }
                });

                ticker.increment(30, SECONDS);
                sqlTaskManager.failStuckSplitTasks();

                mockSplitRunner.waitForFinish();
                List<TaskInfo> taskInfos = sqlTaskManager.getAllTaskInfo();
                assertThat(taskInfos).hasSize(1);

                TaskInfo taskInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, taskInfos.get(0));
                assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FAILED);
            }
        }
        finally {
            mockSplitRunner.close();
            taskExecutor.stop();
            taskManagementExecutor.close();
        }
    }

    @ParameterizedTest
    @EnumSource(ExecutorType.class)
    @Timeout(30)
    public void testStuckSplitsWarningThresholdBeforeTimeout(ExecutorType executorType)
            throws InterruptedException, ExecutionException, TimeoutException
    {
        TestingTicker ticker = new TestingTicker();
        TaskManagementExecutor taskManagementExecutor = new TaskManagementExecutor();
        Duration warningThreshold = new Duration(10, SECONDS);
        Duration interruptTimeout = new Duration(30, SECONDS);

        TaskId taskId = new TaskId(new StageId("query", 0), 1, 0);

        TaskExecutor taskExecutor = createTaskExecutor(executorType, ticker, warningThreshold);
        TaskHandle taskHandle = taskExecutor.addTask(
                taskId,
                () -> 1.0,
                1,
                new Duration(1, SECONDS),
                OptionalInt.of(1),
                NO_TASK_MEMORY);

        MockSplitRunner mockSplitRunner = new MockSplitRunner();
        taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(mockSplitRunner));

        taskExecutor.start();
        try {
            mockSplitRunner.waitForStart();

            TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                    .setInterruptStuckSplitTasksEnabled(true)
                    .setInterruptStuckSplitTasksDetectionInterval(new Duration(10, SECONDS))
                    .setInterruptStuckSplitTasksWarningThreshold(warningThreshold)
                    .setInterruptStuckSplitTasksTimeout(interruptTimeout);

            AtomicBoolean matchPredicate = new AtomicBoolean(false);
            try (SqlTaskManager sqlTaskManager = createSqlTaskManager(taskManagerConfig, new NodeMemoryConfig(), taskExecutor, taskManagementExecutor, _ -> matchPredicate.get())) {
                sqlTaskManager.addStateChangeListener(taskId, state -> {
                    if (state.isTerminatingOrDone() && !taskHandle.isDestroyed()) {
                        taskExecutor.removeTask(taskHandle);
                    }
                });

                // Below warning threshold: not warned and not failed
                ticker.increment(5, SECONDS);
                assertThat(getRunAwaySplitCount(taskExecutor)).isEqualTo(0);
                sqlTaskManager.failStuckSplitTasks();
                assertThat(sqlTaskManager.getTaskInfo(taskId).taskStatus().state()).isEqualTo(TaskState.RUNNING);

                // Above warning threshold (15s > 10s), below interrupt timeout (15s < 30s): marks isPrinted() without failing task
                ticker.increment(10, SECONDS);
                assertThat(getRunAwaySplitCount(taskExecutor)).isEqualTo(1);
                assertThat(taskExecutor.getMaxActiveSplitsInfo()).startsWith("1 splits have been continuously active for more than 10.00s\n");

                assertThat(taskExecutor.getStuckSplitTaskIds(warningThreshold, RunningSplitInfo::isPrinted)).isEmpty();
                sqlTaskManager.failStuckSplitTasks();
                assertThat(taskExecutor.getStuckSplitTaskIds(warningThreshold, RunningSplitInfo::isPrinted)).containsExactly(taskId);
                assertThat(sqlTaskManager.getTaskInfo(taskId).taskStatus().state()).isEqualTo(TaskState.RUNNING);
                assertThat(mockSplitRunner.isFinished()).isFalse();

                // Above interrupt timeout (35s > 30s) with non-matching stack predicate: running task stays RUNNING
                ticker.increment(20, SECONDS);
                sqlTaskManager.failStuckSplitTasks();
                assertThat(sqlTaskManager.getTaskInfo(taskId).taskStatus().state()).isEqualTo(TaskState.RUNNING);
                assertThat(mockSplitRunner.isFinished()).isFalse();

                // Matching stack predicate fails the task
                matchPredicate.set(true);
                sqlTaskManager.failStuckSplitTasks();

                mockSplitRunner.waitForFinish();
                TaskInfo taskInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, sqlTaskManager.getTaskInfo(taskId));
                assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FAILED);
            }
        }
        finally {
            mockSplitRunner.close();
            taskExecutor.stop();
            taskManagementExecutor.close();
        }
    }

    @Test
    @Timeout(30)
    public void testInterruptedSplitExitClosesPageSource()
            throws Exception
    {
        TestingTicker ticker = new TestingTicker();
        TaskManagementExecutor taskManagementExecutor = new TaskManagementExecutor();
        TaskExecutor taskExecutor = createTaskExecutor(ExecutorType.THREAD_PER_DRIVER, ticker, new Duration(10, SECONDS));
        InterruptingFailurePageSourceProvider pageSourceProvider = new InterruptingFailurePageSourceProvider();
        LocalExecutionPlanner planner = createTestingPlanner(pageSourceProvider);

        taskExecutor.start();
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(new TaskManagerConfig(), new NodeMemoryConfig(), taskExecutor, taskManagementExecutor, planner, _ -> false)) {
            TaskId taskId = new TaskId(new StageId("query", 0), 1, 0);
            sqlTaskManager.updateTask(
                    TEST_SESSION,
                    taskId,
                    Span.getInvalid(),
                    Optional.of(PLAN_FRAGMENT),
                    ImmutableMap.of(),
                    ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                    PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds(),
                    ImmutableMap.of(),
                    Optional.empty(),
                    false,
                    ImmutableList.of(),
                    Optional.empty(),
                    0,
                    false);

            assertThat(pageSourceProvider.closed.await(10, SECONDS)).isTrue();
            TaskInfo taskInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, sqlTaskManager.getTaskInfo(taskId));
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FAILED);
        }
        finally {
            taskExecutor.stop();
            taskManagementExecutor.close();
        }
    }

    @ParameterizedTest
    @EnumSource(ExecutorType.class)
    @Timeout(30)
    public void testReinterruptCancelingTaskWithStuckSplit(ExecutorType executorType)
            throws Exception
    {
        TestingTicker ticker = new TestingTicker();
        TaskManagementExecutor taskManagementExecutor = new TaskManagementExecutor();
        Duration terminationTimeout = new Duration(10, SECONDS);
        Duration warningThreshold = new Duration(20, SECONDS);
        Duration interruptTimeout = new Duration(30, SECONDS);

        TaskExecutor taskExecutor = createTaskExecutor(executorType, ticker, warningThreshold);
        SwallowingFirstInterruptPageSourceProvider pageSourceProvider = new SwallowingFirstInterruptPageSourceProvider();
        LocalExecutionPlanner planner = createTestingPlanner(pageSourceProvider);

        TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                .setInterruptStuckSplitTasksEnabled(true)
                .setTaskTerminationTimeout(terminationTimeout)
                .setInterruptStuckSplitTasksDetectionInterval(new Duration(10, SECONDS))
                .setInterruptStuckSplitTasksWarningThreshold(warningThreshold)
                .setInterruptStuckSplitTasksTimeout(interruptTimeout);

        taskExecutor.start();
        try (SqlTaskManager sqlTaskManager = createSqlTaskManager(
                taskManagerConfig,
                new NodeMemoryConfig(),
                taskExecutor,
                taskManagementExecutor,
                planner,
                // Predicate returns false to verify terminating tasks are re-interrupted regardless of stack trace
                _ -> false)) {
            try {
                TaskId taskId = new TaskId(new StageId("query", 0), 1, 0);
                sqlTaskManager.updateTask(
                        TEST_SESSION,
                        taskId,
                        Span.getInvalid(),
                        Optional.of(PLAN_FRAGMENT),
                        ImmutableMap.of(),
                        ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                        PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds(),
                        ImmutableMap.of(),
                        Optional.empty(),
                        false,
                        ImmutableList.of(),
                        Optional.empty(),
                        0,
                        false);

                assertThat(pageSourceProvider.started.await(10, SECONDS)).isTrue();

                // Cancel the task; initial Driver.close() interrupts the split once, which the page source swallows
                sqlTaskManager.cancelTask(taskId);
                assertThat(pageSourceProvider.firstInterruptSwallowed.await(10, SECONDS)).isTrue();
                assertThat(sqlTaskManager.getTaskInfo(taskId).taskStatus().state()).isEqualTo(TaskState.CANCELING);

                // Before taskTerminationTimeout is exceeded, failStuckSplitTasks() does not re-interrupt yet
                ticker.increment(5, SECONDS);
                sqlTaskManager.failStuckSplitTasks();
                assertThat(pageSourceProvider.secondInterruptReceived.getCount()).isEqualTo(1);
                assertThat(sqlTaskManager.getTaskInfo(taskId).taskStatus().state()).isEqualTo(TaskState.CANCELING);

                // Once taskTerminationTimeout is exceeded (15s > 10s), failStuckSplitTasks() re-interrupts the split
                // even though stuckSplitStackTracePredicate returns false, allowing the task to finish CANCELED
                ticker.increment(10, SECONDS);
                sqlTaskManager.failStuckSplitTasks();
                assertThat(pageSourceProvider.secondInterruptReceived.await(10, SECONDS)).isTrue();

                TaskInfo taskInfo = pollTerminatingTaskInfoUntilDone(sqlTaskManager, sqlTaskManager.getTaskInfo(taskId));
                assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.CANCELED);
            }
            finally {
                pageSourceProvider.unblock.countDown();
            }
        }
        finally {
            taskExecutor.stop();
            taskManagementExecutor.close();
        }
    }

    private static TaskExecutor createTaskExecutor(ExecutorType executorType, TestingTicker ticker, Duration stuckSplitsWarningThreshold)
    {
        return switch (executorType) {
            case TIME_SHARING -> new TimeSharingTaskExecutor(
                    4,
                    8,
                    3,
                    4,
                    stuckSplitsWarningThreshold,
                    testingVersionEmbedder(),
                    noopTracer(),
                    new MultilevelSplitQueue(2),
                    ticker,
                    true);
            case THREAD_PER_DRIVER -> new ThreadPerDriverTaskExecutor(
                    noopTracer(),
                    testingVersionEmbedder(),
                    new FairScheduler(4, "SplitRunner-%d", ticker),
                    ticker,
                    stuckSplitsWarningThreshold,
                    3,
                    4,
                    8,
                    true,
                    DataSize.ofBytes(0));
        };
    }

    private static long getRunAwaySplitCount(TaskExecutor taskExecutor)
    {
        if (taskExecutor instanceof TimeSharingTaskExecutor timeSharing) {
            return timeSharing.getRunAwaySplitCount();
        }
        return ((ThreadPerDriverTaskExecutor) taskExecutor).getRunAwaySplitCount();
    }

    private SqlTaskManager createSqlTaskManager(
            TaskManagerConfig taskManagerConfig,
            NodeMemoryConfig nodeMemoryConfig,
            TaskExecutor taskExecutor,
            TaskManagementExecutor taskManagementExecutor,
            Predicate<List<StackTraceElement>> stuckSplitStackTracePredicate)
    {
        return createSqlTaskManager(taskManagerConfig, nodeMemoryConfig, taskExecutor, taskManagementExecutor, createTestingPlanner(), stuckSplitStackTracePredicate);
    }

    private SqlTaskManager createSqlTaskManager(
            TaskManagerConfig taskManagerConfig,
            NodeMemoryConfig nodeMemoryConfig,
            TaskExecutor taskExecutor,
            TaskManagementExecutor taskManagementExecutor,
            LocalExecutionPlanner planner,
            Predicate<List<StackTraceElement>> stuckSplitStackTracePredicate)
    {
        return new SqlTaskManager(
                new EmbedVersion("testversion"),
                new NoConnectorServicesProvider(),
                planner,
                Optional.empty(),
                new WorkerLanguageFunctionProvider(new LanguageFunctionEngineManager(), PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getTypeManager()),
                new BaseTestSqlTaskManager.MockLocationFactory(),
                taskExecutor,
                new NodeInfo("test"),
                new LocalMemoryManager(new NodeMemoryConfig()),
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
                stuckSplitStackTracePredicate);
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

    private static class InterruptingFailurePageSourceProvider
            implements ConnectorPageSourceProviderFactory, ConnectorPageSourceProvider
    {
        private final CountDownLatch closed = new CountDownLatch(1);

        @Override
        public ConnectorPageSourceProvider createPageSourceProvider(MemoryContext memoryContext)
        {
            return this;
        }

        @Override
        public ConnectorPageSource createPageSource(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorSplit split,
                ConnectorTableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                MemoryContext memoryContext)
        {
            return new ConnectorPageSource()
            {
                @Override
                public long getCompletedBytes()
                {
                    return 0;
                }

                @Override
                public long getReadTimeNanos()
                {
                    return 0;
                }

                @Override
                public boolean isFinished()
                {
                    return false;
                }

                @Override
                public SourcePage getNextSourcePage()
                {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("interrupted failure");
                }

                @Override
                public void close()
                {
                    closed.countDown();
                }
            };
        }
    }

    private static class SwallowingFirstInterruptPageSourceProvider
            implements ConnectorPageSourceProviderFactory, ConnectorPageSourceProvider
    {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch firstInterruptSwallowed = new CountDownLatch(1);
        private final CountDownLatch secondInterruptReceived = new CountDownLatch(1);
        private final CountDownLatch unblock = new CountDownLatch(1);

        @Override
        public ConnectorPageSourceProvider createPageSourceProvider(MemoryContext memoryContext)
        {
            return this;
        }

        @Override
        public ConnectorPageSource createPageSource(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorSplit split,
                ConnectorTableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                MemoryContext memoryContext)
        {
            return new ConnectorPageSource()
            {
                private volatile boolean closed;

                @Override
                public long getCompletedBytes()
                {
                    return 0;
                }

                @Override
                public long getReadTimeNanos()
                {
                    return 0;
                }

                @Override
                public boolean isFinished()
                {
                    return closed;
                }

                @Override
                public SourcePage getNextSourcePage()
                {
                    started.countDown();
                    try {
                        unblock.await();
                        return null;
                    }
                    catch (InterruptedException _) {
                        // Simulate a split/connector library that swallows the initial cancellation interrupt
                        firstInterruptSwallowed.countDown();
                    }

                    try {
                        unblock.await();
                    }
                    catch (InterruptedException e) {
                        secondInterruptReceived.countDown();
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("Interrupted on re-interruption", e);
                    }
                    return null;
                }

                @Override
                public void close()
                {
                    closed = true;
                }
            };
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

    private static class MockSplitRunner
            implements SplitRunner
    {
        private final SettableFuture<Void> startedFuture = SettableFuture.create();
        private final SettableFuture<Void> finishedFuture = SettableFuture.create();

        @GuardedBy("this")
        private Thread runnerThread;
        @GuardedBy("this")
        private boolean closed;

        public void waitForStart()
                throws ExecutionException, InterruptedException, TimeoutException
        {
            startedFuture.get(10, SECONDS);
        }

        public void waitForFinish()
                throws ExecutionException, InterruptedException, TimeoutException
        {
            finishedFuture.get(10, SECONDS);
        }

        @Override
        public int getPipelineId()
        {
            return 0;
        }

        @Override
        public Span getPipelineSpan()
        {
            return Span.getInvalid();
        }

        @Override
        public synchronized boolean isFinished()
        {
            return closed;
        }

        @Override
        public ListenableFuture<Void> processFor(Duration duration)
        {
            startedFuture.set(null);
            synchronized (this) {
                runnerThread = Thread.currentThread();

                if (closed) {
                    finishedFuture.set(null);
                    return immediateVoidFuture();
                }
            }

            while (true) {
                try {
                    Thread.sleep(100000);
                }
                catch (InterruptedException _) {
                    break;
                }
            }

            synchronized (this) {
                closed = true;
            }
            finishedFuture.set(null);

            return immediateVoidFuture();
        }

        @Override
        public String getInfo()
        {
            return "MockSplitRunner";
        }

        @Override
        public synchronized void close()
        {
            closed = true;

            if (runnerThread != null) {
                runnerThread.interrupt();
            }
        }
    }
}
