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

import io.airlift.concurrent.SetThreadName;
import io.airlift.units.DataSize;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.trino.Session;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.v2.V2LocalExecutionPlan;
import io.trino.execution.v2.V2LocalExecutionPlanner;
import io.trino.execution.v2.V2LocalExecutionPlanner.Declined;
import io.trino.execution.v2.V2LocalExecutionPlanner.Preparation;
import io.trino.execution.v2.V2LocalExecutionPlanner.Prepared;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.NodeMemoryConfig.V2BudgetMode;
import io.trino.memory.QueryContext;
import io.trino.operator.TaskContext;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.sql.planner.LocalExecutionPlanner.LocalExecutionPlan;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.tracing.TrinoAttributes;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.Executor;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.trino.SystemSessionProperties.isSpillEnabled;
import static io.trino.execution.v2.V2SessionProperties.isV2ExecutionEnabled;
import static io.trino.memory.ElasticMemoryLimit.elasticMemoryLimit;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.tracing.ScopedSpan.scopedSpan;
import static java.util.Objects.requireNonNull;

public class SqlTaskExecutionFactory
{
    private final Executor taskNotificationExecutor;

    private final TaskExecutor taskExecutor;

    private final LocalExecutionPlanner planner;
    private final Optional<V2LocalExecutionPlanner> v2Planner;
    private final Tracer tracer;
    private final boolean perOperatorCpuTimerEnabled;
    private final boolean cpuTimerEnabled;
    private final boolean spillStorageConfigured;
    private final boolean elasticV2Budget;
    private final Optional<DataSize> configuredMaxQueryMemoryPerNode;
    private final Runnable onV2TaskBound;

    public SqlTaskExecutionFactory(
            Executor taskNotificationExecutor,
            TaskExecutor taskExecutor,
            LocalExecutionPlanner planner,
            Optional<V2LocalExecutionPlanner> v2Planner,
            Tracer tracer,
            TaskManagerConfig config,
            boolean spillStorageConfigured,
            NodeMemoryConfig nodeMemoryConfig,
            Runnable onV2TaskBound)
    {
        this.taskNotificationExecutor = requireNonNull(taskNotificationExecutor, "taskNotificationExecutor is null");
        this.taskExecutor = requireNonNull(taskExecutor, "taskExecutor is null");
        this.planner = requireNonNull(planner, "planner is null");
        this.v2Planner = requireNonNull(v2Planner, "v2Planner is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.perOperatorCpuTimerEnabled = config.isPerOperatorCpuTimerEnabled();
        this.cpuTimerEnabled = config.isTaskCpuTimerEnabled();
        this.spillStorageConfigured = spillStorageConfigured;
        this.elasticV2Budget = nodeMemoryConfig.getV2BudgetMode() == V2BudgetMode.ELASTIC;
        this.configuredMaxQueryMemoryPerNode = nodeMemoryConfig.configuredMaxQueryMemoryPerNode();
        this.onV2TaskBound = requireNonNull(onV2TaskBound, "onV2TaskBound is null");
    }

    public SqlTaskExecution create(
            Session session,
            Span taskSpan,
            QueryContext queryContext,
            TaskStateMachine taskStateMachine,
            OutputBuffer outputBuffer,
            PlanFragment fragment,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            Runnable notifyStatusChanged)
    {
        boolean v2 = v2Planner.isPresent() && isV2ExecutionEnabled(session);
        TaskContext taskContext = null;
        if (!v2) {
            taskContext = addStockTaskContext(session, queryContext, taskStateMachine, tableCredentials, notifyStatusChanged);
        }

        List<? extends TaskPipeline> pipelines;
        List<PlanNodeId> partitionedSourceOrder;
        try (SetThreadName _ = new SetThreadName("Task-" + taskStateMachine.getTaskId())) {
            try (var ignoredSpan = scopedSpan(tracer, "local-planner")) {
                // Only preflight can fall back. Planning can evaluate expressions and acquire resources.
                Preparation preparation = v2 ? prepareV2(session, fragment, taskSpan) : new Declined("V2 execution is disabled");
                if (preparation instanceof Declined(String reason) && outputBuffer.getUndecidedOutput().isPresent()) {
                    // The stock engine cannot hold its output until the coordinator chooses the output type
                    throw new TrinoException(GENERIC_INTERNAL_ERROR, "Task with an undecided output requires V2 execution: " + reason);
                }
                if (preparation instanceof Prepared prepared) {
                    BoundV2Task bound = bindV2(session, taskSpan, queryContext, taskStateMachine, outputBuffer, prepared, tableCredentials, notifyStatusChanged);
                    taskContext = bound.taskContext();
                    pipelines = bound.plan().pipelines();
                    partitionedSourceOrder = bound.plan().partitionedSourceOrder();
                }
                else {
                    if (v2) {
                        // The fragment falls back to the stock engine
                        taskContext = addStockTaskContext(session, queryContext, taskStateMachine, tableCredentials, notifyStatusChanged);
                    }
                    taskSpan.setAttribute(TrinoAttributes.EXECUTION_ENGINE, "stock");
                    LocalExecutionPlan plan = planner.plan(
                            taskContext,
                            fragment.getRoot(),
                            fragment.getPartitionCount(),
                            fragment.getOutputPartitioningScheme(),
                            fragment.getOutputSkewedBucketCount(),
                            fragment.isSampleOutputKeys(),
                            fragment.getPartitionedSources(),
                            outputBuffer);
                    pipelines = plan.getDriverFactories();
                    partitionedSourceOrder = plan.getPartitionedSourceOrder();
                }
            }
            catch (Throwable e) {
                // planning failed
                taskStateMachine.failed(e);
                throwIfUnchecked(e);
                throw new RuntimeException(e);
            }
        }
        return new SqlTaskExecution(
                taskStateMachine,
                taskContext,
                taskSpan,
                outputBuffer,
                pipelines,
                partitionedSourceOrder,
                taskExecutor,
                tracer,
                taskNotificationExecutor);
    }

    private TaskContext addStockTaskContext(
            Session session,
            QueryContext queryContext,
            TaskStateMachine taskStateMachine,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            Runnable notifyStatusChanged)
    {
        return queryContext.addTaskContext(
                taskStateMachine,
                tableCredentials,
                session,
                notifyStatusChanged,
                perOperatorCpuTimerEnabled,
                cpuTimerEnabled);
    }

    /**
     * Creates a task the V2 control plane admitted, from the fragment the worker prepared before it created the task.
     */
    V2TaskExecution createV2(
            Session session,
            Span taskSpan,
            QueryContext queryContext,
            TaskStateMachine taskStateMachine,
            OutputBuffer outputBuffer,
            Prepared prepared,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            Runnable notifyStatusChanged,
            V2TaskExecution.SplitListener splitListener)
    {
        BoundV2Task bound;
        try (SetThreadName _ = new SetThreadName("Task-" + taskStateMachine.getTaskId())) {
            try (var ignoredSpan = scopedSpan(tracer, "local-planner")) {
                bound = bindV2(session, taskSpan, queryContext, taskStateMachine, outputBuffer, prepared, tableCredentials, notifyStatusChanged);
            }
            catch (Throwable e) {
                taskStateMachine.failed(e);
                throwIfUnchecked(e);
                throw new RuntimeException(e);
            }
        }
        return new V2TaskExecution(
                taskStateMachine,
                bound.taskContext(),
                taskSpan,
                outputBuffer,
                bound.plan().pipelines(),
                bound.plan().partitionedSourceOrder(),
                taskExecutor,
                tracer,
                taskNotificationExecutor,
                splitListener);
    }

    private BoundV2Task bindV2(
            Session session,
            Span taskSpan,
            QueryContext queryContext,
            TaskStateMachine taskStateMachine,
            OutputBuffer outputBuffer,
            Prepared prepared,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            Runnable notifyStatusChanged)
    {
        V2LocalExecutionPlanner activeV2Planner = v2Planner.orElseThrow();
        BudgetMode budgetMode = spillStorageConfigured && isSpillEnabled(session)
                && queryContext.getMaintenanceHeadroom().maxTicketBytes() > 0
                ? BudgetMode.SPILL_AT_BUDGET
                : BudgetMode.FAIL_AT_BUDGET;
        OptionalLong elasticLimit = elasticV2Budget
                ? elasticMemoryLimit(session, configuredMaxQueryMemoryPerNode, queryContext.getMemoryPool().getMaxBytes())
                : OptionalLong.empty();
        TaskContext taskContext = queryContext.addV2TaskContext(
                taskStateMachine,
                tableCredentials,
                session,
                notifyStatusChanged,
                perOperatorCpuTimerEnabled,
                cpuTimerEnabled,
                budgetMode,
                elasticLimit);
        // Signal after the query's DynamicQueryBudget is published so a concurrent controller pass sees it.
        onV2TaskBound.run();
        if (budgetMode == BudgetMode.SPILL_AT_BUDGET) {
            // A task is done only once every driver has ended, whether it finished, failed or was canceled.
            TaskId taskId = taskStateMachine.getTaskId();
            taskStateMachine.addStateChangeListener(state -> {
                if (state.isDone()) {
                    activeV2Planner.deleteTaskSpill(taskId);
                }
            });
        }
        taskSpan.setAttribute(TrinoAttributes.EXECUTION_ENGINE, "v2");
        return new BoundV2Task(taskContext, activeV2Planner.bind(taskContext, prepared, outputBuffer));
    }

    Preparation preparation(Session session, PlanFragment fragment)
    {
        return taskExecutor instanceof ThreadPerDriverTaskExecutor
                ? V2LocalExecutionPlanner.prepare(session, fragment)
                : new Declined("V2 requires the thread-per-driver executor");
    }

    private record BoundV2Task(TaskContext taskContext, V2LocalExecutionPlan plan) {}

    private Preparation prepareV2(Session session, PlanFragment fragment, Span taskSpan)
    {
        Preparation preparation = preparation(session, fragment);
        if (preparation instanceof Declined(String reason)) {
            taskSpan.setAttribute(TrinoAttributes.EXECUTION_FALLBACK, reason);
        }
        return preparation;
    }
}
