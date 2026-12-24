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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.trino.FeaturesConfig;
import io.trino.Session;
import io.trino.execution.SplitAssignment;
import io.trino.execution.SqlTaskExecutionFactory;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.TestingPageSourceProvider;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.NodeMemoryConfig.V2BudgetMode;
import io.trino.memory.QueryContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.output.TestPagePartitioner.TestOutputBuffer;
import io.trino.spi.QueryId;
import io.trino.spi.type.Type;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.sql.gen.OrderingCompiler;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.TestingV2Tasks.v2SessionPropertyManager;
import static io.trino.execution.v2.TestingV2LocalExecutionPlanner.createTestingV2Planner;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestV2TaskPlanning
{
    @ParameterizedTest
    @CsvSource({
            "false, false, true,  default, NONE",
            "true,  false, true,  default, FAIL_AT_BUDGET",
            "true,  true,  true,  default, SPILL_AT_BUDGET",
            "true,  true,  false, default, FAIL_AT_BUDGET",
            "true,  true,  true,  zero,    FAIL_AT_BUDGET",
    })
    void testV2BudgetModeSelection(
            boolean v2Enabled,
            boolean spillEnabled,
            boolean spillPathsConfigured,
            String headroomSetting,
            String expectedMode)
            throws Exception
    {
        var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
        taskExecutor.start();
        try (var executor = newSingleThreadScheduledExecutor()) {
            var v2Planner = createTestingV2Planner(_ -> new TestingPageSourceProvider(), new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators()));
            var limit = DataSize.of(10, MEGABYTE);
            var nodeMemoryConfig = new NodeMemoryConfig()
                    .setHeapHeadroom("20MB")
                    .setMaxQueryMemoryPerNode("40MB");
            if (headroomSetting.equals("zero")) {
                nodeMemoryConfig.setMaintenanceHeadroom(DataSize.ofBytes(0));
            }
            var featuresConfig = new FeaturesConfig();
            if (spillPathsConfigured) {
                featuresConfig.setSpillerSpillPaths(ImmutableList.of("/tmp/spill"));
            }
            var memoryManager = new LocalMemoryManager(nodeMemoryConfig, new TaskManagerConfig().setV2ExecutionEnabled(true), featuresConfig, DataSize.of(100, MEGABYTE).toBytes());

            Session session = testSessionBuilder(v2SessionPropertyManager())
                    .setQueryId(new QueryId("q_" + v2Enabled + "_" + spillEnabled + "_" + spillPathsConfigured + "_" + headroomSetting))
                    .setSystemProperty(V2_EXECUTION_ENABLED, String.valueOf(v2Enabled))
                    .setSystemProperty(SPILL_ENABLED, String.valueOf(spillEnabled))
                    .build();
            var query = new QueryContext(
                    session.getQueryId(),
                    limit,
                    memoryManager.getMemoryPool(),
                    new TestingGcMonitor(),
                    executor,
                    DriverYieldScanner.NOOP,
                    executor,
                    limit,
                    new SpillSpaceTracker(limit),
                    memoryManager.getMaintenanceHeadroom());
            var v2TaskBound = new AtomicInteger();
            var budgetPublishedAtBind = new AtomicBoolean();
            var factory = new SqlTaskExecutionFactory(executor, taskExecutor, createTestingPlanner(), Optional.of(v2Planner), noopTracer(), new TaskManagerConfig(), spillPathsConfigured, V2BudgetMode.FIXED, () -> {
                budgetPublishedAtBind.set(query.getDynamicQueryBudget().isPresent());
                v2TaskBound.incrementAndGet();
            });
            var state = new TaskStateMachine(new TaskId(new StageId(session.getQueryId(), 0), 0, 0), executor);
            factory.create(session, noopTracer().spanBuilder("task").startSpan(), query, state, new TestOutputBuffer(), PLAN_FRAGMENT, ImmutableMap.of(), () -> {});

            assertThat(v2TaskBound).hasValue(v2Enabled ? 1 : 0);
            assertThat(budgetPublishedAtBind.get()).isEqualTo(v2Enabled);
            if (expectedMode.equals("NONE")) {
                assertThat(query.getDynamicQueryBudget()).isEmpty();
            }
            else {
                assertThat(query.getDynamicQueryBudget().orElseThrow().mode()).isEqualTo(BudgetMode.valueOf(expectedMode));
            }

            state.cancel();
            assertThat(state.getStateChange(TaskState.CANCELING).get(10, SECONDS)).isEqualTo(TaskState.CANCELED);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @ParameterizedTest
    @EnumSource(names = {"FINISHED", "FAILED", "CANCELED"})
    void testEndedTaskDeletesItsSpillRuns(TaskState end)
            throws Exception
    {
        var deleted = new CopyOnWriteArrayList<TaskId>();
        var spillStorage = new SpillStorage()
        {
            @Override
            public long serdeBufferBytes(long pageBytes)
            {
                return 0;
            }

            @Override
            public SpillRunWriter createRun(List<Type> types, long bufferBytes, ExecutionContext context)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public SpillRunReader openRunRange(SpillRunHandle handle, List<Type> types, long offset, long length, long bufferBytes, ExecutionContext context)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteRun(SpillRunHandle handle)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteTaskRuns(TaskId taskId)
            {
                deleted.add(taskId);
            }
        };
        var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
        taskExecutor.start();
        try (var executor = newSingleThreadScheduledExecutor()) {
            Session session = testSessionBuilder(v2SessionPropertyManager())
                    .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                    .setSystemProperty(SPILL_ENABLED, "true")
                    .build();
            var limit = DataSize.of(10, MEGABYTE);
            var nodeMemoryConfig = new NodeMemoryConfig()
                    .setHeapHeadroom("20MB")
                    .setMaxQueryMemoryPerNode("40MB");
            var memoryManager = new LocalMemoryManager(
                    nodeMemoryConfig,
                    new TaskManagerConfig().setV2ExecutionEnabled(true),
                    new FeaturesConfig().setSpillerSpillPaths(ImmutableList.of("/tmp/spill")),
                    DataSize.of(100, MEGABYTE).toBytes());
            var query = new QueryContext(
                    session.getQueryId(),
                    limit,
                    memoryManager.getMemoryPool(),
                    new TestingGcMonitor(),
                    executor,
                    DriverYieldScanner.NOOP,
                    executor,
                    limit,
                    new SpillSpaceTracker(limit),
                    memoryManager.getMaintenanceHeadroom());
            var planner = createTestingV2Planner(_ -> new TestingPageSourceProvider(), new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators()), new TaskManagerConfig(), Optional.of(spillStorage));
            var factory = new SqlTaskExecutionFactory(executor, taskExecutor, createTestingPlanner(), Optional.of(planner), noopTracer(), new TaskManagerConfig(), true, V2BudgetMode.FIXED, () -> {});
            var state = new TaskStateMachine(new TaskId(new StageId(session.getQueryId(), 0), 0, 0), executor);
            var outputBuffer = new TestOutputBuffer()
            {
                @Override
                public BufferState getState()
                {
                    return BufferState.FINISHED;
                }
            };
            var execution = factory.create(session, noopTracer().spanBuilder("task").startSpan(), query, state, outputBuffer, PLAN_FRAGMENT, ImmutableMap.of(), () -> {});
            assertThat(query.getDynamicQueryBudget().orElseThrow().mode()).isEqualTo(BudgetMode.SPILL_AT_BUDGET);
            assertThat(deleted).isEmpty();

            switch (end) {
                case FINISHED -> execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), true)));
                case FAILED -> state.failed(new IllegalStateException("task failed"));
                default -> state.cancel();
            }
            assertEventually(() -> assertThat(deleted).containsExactly(state.getTaskId()));
            assertThat(state.getState()).isEqualTo(end);
        }
        finally {
            taskExecutor.stop();
        }
    }
}
