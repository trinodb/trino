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
import io.trino.memory.NodeMemoryConfig.V2BudgetMode;
import io.trino.memory.QueryContext;
import io.trino.operator.TaskContext;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.sql.planner.LocalExecutionPlanner.LocalExecutionPlan;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.tracing.TrinoAttributes;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executor;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.trino.SystemSessionProperties.isSpillEnabled;
import static io.trino.execution.v2.V2SessionProperties.isV2ExecutionEnabled;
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
    private final boolean spillPathsConfigured;
    private final V2BudgetMode v2BudgetMode;
    private final Runnable onV2TaskBound;

    public SqlTaskExecutionFactory(
            Executor taskNotificationExecutor,
            TaskExecutor taskExecutor,
            LocalExecutionPlanner planner,
            Optional<V2LocalExecutionPlanner> v2Planner,
            Tracer tracer,
            TaskManagerConfig config,
            boolean spillPathsConfigured,
            V2BudgetMode v2BudgetMode,
            Runnable onV2TaskBound)
    {
        this.taskNotificationExecutor = requireNonNull(taskNotificationExecutor, "taskNotificationExecutor is null");
        this.taskExecutor = requireNonNull(taskExecutor, "taskExecutor is null");
        this.planner = requireNonNull(planner, "planner is null");
        this.v2Planner = requireNonNull(v2Planner, "v2Planner is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.perOperatorCpuTimerEnabled = config.isPerOperatorCpuTimerEnabled();
        this.cpuTimerEnabled = config.isTaskCpuTimerEnabled();
        this.spillPathsConfigured = spillPathsConfigured;
        this.v2BudgetMode = requireNonNull(v2BudgetMode, "v2BudgetMode is null");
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
                Optional<Prepared> prepared = v2 ? prepareV2(session, fragment, taskSpan) : Optional.empty();
                if (prepared.isPresent()) {
                    V2LocalExecutionPlanner activeV2Planner = v2Planner.orElseThrow();
                    BudgetMode budgetMode = spillPathsConfigured && isSpillEnabled(session)
                            && queryContext.getMaintenanceHeadroom().maxTicketBytes() > 0
                            ? BudgetMode.SPILL_AT_BUDGET
                            : BudgetMode.FAIL_AT_BUDGET;
                    taskContext = queryContext.addV2TaskContext(
                            taskStateMachine,
                            tableCredentials,
                            session,
                            notifyStatusChanged,
                            perOperatorCpuTimerEnabled,
                            cpuTimerEnabled,
                            budgetMode,
                            v2BudgetMode == V2BudgetMode.ELASTIC);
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
                    V2LocalExecutionPlan plan = activeV2Planner.bind(taskContext, prepared.orElseThrow(), outputBuffer);
                    pipelines = plan.pipelines();
                    partitionedSourceOrder = plan.partitionedSourceOrder();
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
                            fragment.getOutputPartitioningScheme(),
                            fragment.getOutputSkewedBucketCount(),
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

    private Optional<Prepared> prepareV2(Session session, PlanFragment fragment, Span taskSpan)
    {
        Preparation preparation = taskExecutor instanceof ThreadPerDriverTaskExecutor
                ? V2LocalExecutionPlanner.prepare(session, fragment)
                : new Declined("V2 requires the thread-per-driver executor");
        return switch (preparation) {
            case Prepared prepared -> Optional.of(prepared);
            case Declined(String reason) -> {
                taskSpan.setAttribute(TrinoAttributes.EXECUTION_FALLBACK, reason);
                yield Optional.empty();
            }
        };
    }
}
