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
package io.trino.memory;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.stats.GcMonitor;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.V2TaskMemory;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.memory.context.MemoryTrackingContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.TaskContext;
import io.trino.spi.QueryId;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.base.Verify.verifyNotNull;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.ExceededMemoryLimitException.exceededLocalUserMemoryLimit;
import static io.trino.ExceededSpillLimitException.exceededPerQueryLocalLimit;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.operator.Operator.NOT_BLOCKED;
import static io.trino.operator.TaskContext.createTaskContext;
import static java.lang.String.format;
import static java.util.Map.Entry.comparingByValue;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;

@ThreadSafe
public class QueryContext
{
    private static final long GUARANTEED_MEMORY = DataSize.of(1, MEGABYTE).toBytes();

    private final QueryId queryId;
    private final GcMonitor gcMonitor;
    private final Executor notificationExecutor;
    private final DriverYieldScanner yieldScanner;
    private final ScheduledExecutorService timeoutExecutor;
    private final long maxSpill;
    private final SpillSpaceTracker spillSpaceTracker;
    private final Map<TaskId, TaskContext> taskContexts = new ConcurrentHashMap<>();

    private volatile boolean memoryLimitsInitialized;

    // TODO: This field should be final. However, due to the way QueryContext is constructed the memory limit is not known in advance
    @GuardedBy("this")
    private long maxUserMemory;

    private final MemoryPool memoryPool;
    private final long guaranteedMemory;
    private final MaintenanceHeadroom maintenanceHeadroom;

    @Nullable
    private volatile DynamicQueryBudget dynamicQueryBudget;
    @GuardedBy("this")
    private OptionalLong elasticLimit = OptionalLong.empty();

    @GuardedBy("this")
    private long spillUsed;

    public QueryContext(
            QueryId queryId,
            DataSize maxUserMemory,
            MemoryPool memoryPool,
            GcMonitor gcMonitor,
            Executor notificationExecutor,
            DriverYieldScanner yieldScanner,
            ScheduledExecutorService timeoutExecutor,
            DataSize maxSpill,
            SpillSpaceTracker spillSpaceTracker)
    {
        this(queryId,
                maxUserMemory,
                memoryPool,
                GUARANTEED_MEMORY,
                gcMonitor,
                notificationExecutor,
                yieldScanner,
                timeoutExecutor,
                maxSpill,
                spillSpaceTracker,
                MaintenanceHeadroom.NONE);
    }

    public QueryContext(
            QueryId queryId,
            DataSize maxUserMemory,
            MemoryPool memoryPool,
            long guaranteedMemory,
            GcMonitor gcMonitor,
            Executor notificationExecutor,
            DriverYieldScanner yieldScanner,
            ScheduledExecutorService timeoutExecutor,
            DataSize maxSpill,
            SpillSpaceTracker spillSpaceTracker)
    {
        this(queryId,
                maxUserMemory,
                memoryPool,
                guaranteedMemory,
                gcMonitor,
                notificationExecutor,
                yieldScanner,
                timeoutExecutor,
                maxSpill,
                spillSpaceTracker,
                MaintenanceHeadroom.NONE);
    }

    public QueryContext(
            QueryId queryId,
            DataSize maxUserMemory,
            MemoryPool memoryPool,
            GcMonitor gcMonitor,
            Executor notificationExecutor,
            DriverYieldScanner yieldScanner,
            ScheduledExecutorService timeoutExecutor,
            DataSize maxSpill,
            SpillSpaceTracker spillSpaceTracker,
            MaintenanceHeadroom maintenanceHeadroom)
    {
        this(queryId,
                maxUserMemory,
                memoryPool,
                GUARANTEED_MEMORY,
                gcMonitor,
                notificationExecutor,
                yieldScanner,
                timeoutExecutor,
                maxSpill,
                spillSpaceTracker,
                maintenanceHeadroom);
    }

    private QueryContext(
            QueryId queryId,
            DataSize maxUserMemory,
            MemoryPool memoryPool,
            long guaranteedMemory,
            GcMonitor gcMonitor,
            Executor notificationExecutor,
            DriverYieldScanner yieldScanner,
            ScheduledExecutorService timeoutExecutor,
            DataSize maxSpill,
            SpillSpaceTracker spillSpaceTracker,
            MaintenanceHeadroom maintenanceHeadroom)
    {
        this.queryId = requireNonNull(queryId, "queryId is null");
        this.maxUserMemory = maxUserMemory.toBytes();
        this.memoryPool = requireNonNull(memoryPool, "memoryPool is null");
        this.gcMonitor = requireNonNull(gcMonitor, "gcMonitor is null");
        this.notificationExecutor = requireNonNull(notificationExecutor, "notificationExecutor is null");
        this.yieldScanner = requireNonNull(yieldScanner, "yieldScanner is null");
        this.timeoutExecutor = requireNonNull(timeoutExecutor, "timeoutExecutor is null");
        this.maxSpill = maxSpill.toBytes();
        this.spillSpaceTracker = requireNonNull(spillSpaceTracker, "spillSpaceTracker is null");
        this.guaranteedMemory = guaranteedMemory;
        this.maintenanceHeadroom = requireNonNull(maintenanceHeadroom, "maintenanceHeadroom is null");
    }

    public boolean isMemoryLimitsInitialized()
    {
        return memoryLimitsInitialized;
    }

    // TODO: This method should be removed, and the correct limit set in the constructor. However, due to the way QueryContext is constructed the memory limit is not known in advance
    public void initializeMemoryLimits(boolean resourceOverCommit, long maxUserMemory)
    {
        checkArgument(maxUserMemory >= 0, "maxUserMemory must be >= 0, found: %s", maxUserMemory);
        DynamicQueryBudget budget;
        long effectiveLimit;
        boolean skipBudgetInit;
        synchronized (this) {
            if (elasticLimit.isPresent()) {
                effectiveLimit = elasticLimit.orElseThrow();
            }
            else if (resourceOverCommit) {
                // Allow the query to use the entire pool. This way the worker will kill the query, if it uses the entire local memory pool.
                // The coordinator will kill the query if the cluster runs out of memory.
                effectiveLimit = memoryPool.getMaxBytes();
            }
            else {
                effectiveLimit = maxUserMemory;
            }
            this.maxUserMemory = effectiveLimit;
            skipBudgetInit = memoryLimitsInitialized || elasticLimit.isPresent();
            memoryLimitsInitialized = true;
            budget = this.dynamicQueryBudget;
        }
        if (budget != null && !skipBudgetInit) {
            budget.initializeLimits(effectiveLimit, effectiveLimit);
        }
    }

    @VisibleForTesting
    public synchronized long getMaxUserMemory()
    {
        return maxUserMemory;
    }

    public QueryId getQueryId()
    {
        return queryId;
    }

    private synchronized ListenableFuture<Void> updateUserMemory(TaskId taskId, String allocationTag, long delta)
    {
        if (delta >= 0) {
            enforceUserMemoryLimit(memoryPool.getQueryMemoryReservation(queryId), delta, maxUserMemory);
            ListenableFuture<Void> future = memoryPool.reserve(taskId, allocationTag, delta);
            if (future.isDone()) {
                return NOT_BLOCKED;
            }

            return future;
        }
        memoryPool.free(taskId, allocationTag, -delta);
        return NOT_BLOCKED;
    }

    // TODO Add tagging support for revocable memory reservations if needed
    private synchronized ListenableFuture<Void> updateRevocableMemory(TaskId taskId, long delta)
    {
        if (delta >= 0) {
            ListenableFuture<Void> future = memoryPool.reserveRevocable(taskId, delta);
            if (future.isDone()) {
                return NOT_BLOCKED;
            }

            return future;
        }
        memoryPool.freeRevocable(taskId, -delta);
        return NOT_BLOCKED;
    }

    // TODO move spill tracking to the new memory tracking framework
    public synchronized ListenableFuture<Void> reserveSpill(long bytes)
    {
        checkArgument(bytes >= 0, "bytes is negative");
        if (spillUsed + bytes > maxSpill) {
            throw exceededPerQueryLocalLimit(succinctBytes(maxSpill));
        }
        ListenableFuture<Void> future = spillSpaceTracker.reserve(bytes);
        spillUsed += bytes;
        return future;
    }

    private synchronized boolean tryUpdateUserMemory(TaskId taskId, String allocationTag, long delta)
    {
        if (delta <= 0) {
            ListenableFuture<Void> future = updateUserMemory(taskId, allocationTag, delta);
            // When delta == 0 and the pool is full the future can still not be done,
            // but, for negative deltas it must always be done.
            if (delta < 0) {
                verify(future.isDone(), "future should be done");
            }
            return true;
        }
        if (memoryPool.getQueryMemoryReservation(queryId) + delta > maxUserMemory) {
            return false;
        }
        return memoryPool.tryReserve(taskId, allocationTag, delta);
    }

    public synchronized void freeSpill(long bytes)
    {
        checkArgument(spillUsed - bytes >= 0, "tried to free more memory than is reserved");
        spillUsed -= bytes;
        spillSpaceTracker.free(bytes);
    }

    public MemoryPool getMemoryPool()
    {
        return memoryPool;
    }

    public Optional<DynamicQueryBudget> getDynamicQueryBudget()
    {
        return Optional.ofNullable(dynamicQueryBudget);
    }

    public MaintenanceHeadroom getMaintenanceHeadroom()
    {
        return maintenanceHeadroom;
    }

    public long getUserMemoryReservation()
    {
        return memoryPool.getQueryMemoryReservation(queryId);
    }

    public TaskContext addV2TaskContext(
            TaskStateMachine taskStateMachine,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            Session session,
            Runnable notifyStatusChanged,
            boolean perOperatorCpuTimerEnabled,
            boolean cpuTimerEnabled,
            BudgetMode budgetMode)
    {
        return addV2TaskContext(
                taskStateMachine,
                tableCredentials,
                session,
                notifyStatusChanged,
                perOperatorCpuTimerEnabled,
                cpuTimerEnabled,
                budgetMode,
                OptionalLong.empty());
    }

    public TaskContext addV2TaskContext(
            TaskStateMachine taskStateMachine,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            Session session,
            Runnable notifyStatusChanged,
            boolean perOperatorCpuTimerEnabled,
            boolean cpuTimerEnabled,
            BudgetMode budgetMode,
            OptionalLong elasticLimit)
    {
        TaskId taskId = taskStateMachine.getTaskId();
        DynamicQueryBudget budget = getOrCreateDynamicQueryBudget(budgetMode, elasticLimit);
        V2TaskMemory v2TaskMemory = new V2TaskMemory(taskId, budget);
        UncheckedCloseable failureHook = budget.registerTaskFailureHook(taskStateMachine::failed);
        taskStateMachine.addStateChangeListener(state -> {
            if (state.isTerminatingOrDone()) {
                failureHook.close();
            }
            if (state.isDone()) {
                // Backstop for task contexts without a SqlTask and executions never published before done
                v2TaskMemory.close();
            }
        });
        if (taskStateMachine.getState().isTerminatingOrDone()) {
            failureHook.close();
        }
        if (taskStateMachine.getState().isDone()) {
            v2TaskMemory.close();
        }

        AggregatedMemoryContext taskUserMemory = newRootAggregatedMemoryContext(
                new QueryMemoryReservationHandler(
                        (tag, delta) -> budget.reserveOrWait(taskId, tag, delta),
                        (tag, delta) -> budget.tryReserve(taskId, tag, delta)),
                0L);
        AggregatedMemoryContext taskRevocableMemory = newRootAggregatedMemoryContext(
                new QueryMemoryReservationHandler(
                        (_, delta) -> updateRevocableMemory(taskId, delta),
                        (_, _) -> tryReserveMemoryNotSupported()),
                0L);
        MemoryTrackingContext taskMemoryContext = new MemoryTrackingContext(taskUserMemory, taskRevocableMemory);

        TaskContext taskContext = createTaskContext(
                this,
                taskStateMachine,
                tableCredentials,
                gcMonitor,
                notificationExecutor,
                yieldScanner,
                timeoutExecutor,
                session,
                taskMemoryContext,
                notifyStatusChanged,
                perOperatorCpuTimerEnabled,
                cpuTimerEnabled);
        taskContext.attachV2TaskMemory(v2TaskMemory);
        taskContexts.put(taskId, taskContext);
        return taskContext;
    }

    private synchronized DynamicQueryBudget getOrCreateDynamicQueryBudget(BudgetMode mode, OptionalLong elasticLimit)
    {
        requireNonNull(mode, "mode is null");
        DynamicQueryBudget budget = dynamicQueryBudget;
        if (budget == null) {
            long initialLimit;
            // Only a budget that can spill is elastic; FAIL_AT_BUDGET cannot shrink.
            if (elasticLimit.isPresent() && mode == BudgetMode.SPILL_AT_BUDGET) {
                initialLimit = elasticLimit.orElseThrow();
                maxUserMemory = initialLimit;
                this.elasticLimit = elasticLimit;
            }
            else {
                initialLimit = maxUserMemory;
            }
            budget = new DynamicQueryBudget(queryId, memoryPool, initialLimit, initialLimit, mode);
            dynamicQueryBudget = budget;
        }
        return budget;
    }

    public TaskContext addTaskContext(
            TaskStateMachine taskStateMachine,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            Session session,
            Runnable notifyStatusChanged,
            boolean perOperatorCpuTimerEnabled,
            boolean cpuTimerEnabled)
    {
        TaskId taskId = taskStateMachine.getTaskId();

        // Note that task user memory cannot be closed even when TaskStateMachine reaches a terminal state.
        // Task output buffers may be still live and waiting for consumer to release them.
        AggregatedMemoryContext taskUserMemory = newRootAggregatedMemoryContext(
                new QueryMemoryReservationHandler(
                        (tag, delta) -> updateUserMemory(taskId, tag, delta),
                        (tag, delta) -> tryUpdateUserMemory(taskId, tag, delta)),
                guaranteedMemory);
        AggregatedMemoryContext taskRevocableMemory = newRootAggregatedMemoryContext(
                new QueryMemoryReservationHandler(
                        (_, delta) -> updateRevocableMemory(taskId, delta),
                        (_, _) -> tryReserveMemoryNotSupported()),
                0L);
        MemoryTrackingContext taskMemoryContext = new MemoryTrackingContext(taskUserMemory, taskRevocableMemory);

        TaskContext taskContext = createTaskContext(
                this,
                taskStateMachine,
                tableCredentials,
                gcMonitor,
                notificationExecutor,
                yieldScanner,
                timeoutExecutor,
                session,
                taskMemoryContext,
                notifyStatusChanged,
                perOperatorCpuTimerEnabled,
                cpuTimerEnabled);
        taskContexts.put(taskId, taskContext);
        return taskContext;
    }

    public <C, R> R accept(QueryContextVisitor<C, R> visitor, C context)
    {
        return visitor.visitQueryContext(this, context);
    }

    public <C, R> List<R> acceptChildren(QueryContextVisitor<C, R> visitor, C context)
    {
        return taskContexts.values()
                .stream()
                .map(taskContext -> taskContext.accept(visitor, context))
                .collect(toList());
    }

    public TaskContext getTaskContextByTaskId(TaskId taskId)
    {
        TaskContext taskContext = taskContexts.get(taskId);
        return verifyNotNull(taskContext, "task does not exist");
    }

    private static class QueryMemoryReservationHandler
            implements MemoryReservationHandler
    {
        private final BiFunction<String, Long, ListenableFuture<Void>> reserveMemoryFunction;
        private final BiPredicate<String, Long> tryReserveMemoryFunction;

        public QueryMemoryReservationHandler(
                BiFunction<String, Long, ListenableFuture<Void>> reserveMemoryFunction,
                BiPredicate<String, Long> tryReserveMemoryFunction)
        {
            this.reserveMemoryFunction = requireNonNull(reserveMemoryFunction, "reserveMemoryFunction is null");
            this.tryReserveMemoryFunction = requireNonNull(tryReserveMemoryFunction, "tryReserveMemoryFunction is null");
        }

        @Override
        public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
        {
            return reserveMemoryFunction.apply(allocationTag, delta);
        }

        @Override
        public boolean tryReserveMemory(String allocationTag, long delta)
        {
            return tryReserveMemoryFunction.test(allocationTag, delta);
        }
    }

    private boolean tryReserveMemoryNotSupported()
    {
        throw new UnsupportedOperationException("tryReserveMemory is not supported");
    }

    @GuardedBy("this")
    private void enforceUserMemoryLimit(long allocated, long delta, long maxMemory)
    {
        if (allocated + delta > maxMemory) {
            throw exceededLocalUserMemoryLimit(succinctBytes(maxMemory), getAdditionalFailureInfo(memoryPool, queryId, allocated, delta));
        }
    }

    public static String getAdditionalFailureInfo(MemoryPool memoryPool, QueryId queryId, long allocated, long delta)
    {
        Map<String, Long> queryAllocations = memoryPool.getTaggedMemoryAllocations(queryId);

        String additionalInfo = format("Allocated: %s, Delta: %s", succinctBytes(allocated), succinctBytes(delta));

        // It's possible that a query tries allocating more than the available memory
        // failing immediately before any allocation of that query is tagged
        if (queryAllocations.isEmpty()) {
            return additionalInfo;
        }

        String topConsumers = queryAllocations.entrySet().stream()
                .sorted(comparingByValue(Comparator.reverseOrder()))
                .limit(3)
                .filter(e -> e.getValue() >= 0)
                .collect(toImmutableMap(Entry::getKey, e -> succinctBytes(e.getValue())))
                .toString();

        return format("%s, Top Consumers: %s", additionalInfo, topConsumers);
    }
}
