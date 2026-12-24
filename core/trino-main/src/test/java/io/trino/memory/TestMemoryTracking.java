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

import com.google.common.collect.ImmutableMap;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.MemoryTrackingContext;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverStats;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineContext;
import io.trino.operator.PipelineStats;
import io.trino.operator.TaskContext;
import io.trino.operator.TaskStats;
import io.trino.spi.QueryId;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.SPILL_AT_BUDGET;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestMemoryTracking
{
    private static final DataSize queryMaxMemory = DataSize.of(1, GIGABYTE);
    private static final DataSize memoryPoolSize = DataSize.of(1, GIGABYTE);
    private static final DataSize maxSpillSize = DataSize.of(1, GIGABYTE);
    private static final DataSize queryMaxSpillSize = DataSize.of(1, GIGABYTE);
    private static final SpillSpaceTracker spillSpaceTracker = new SpillSpaceTracker(maxSpillSize);

    private QueryContext queryContext;
    private TaskContext taskContext;
    private PipelineContext pipelineContext;
    private DriverContext driverContext;
    private OperatorContext operatorContext;
    private MemoryPool memoryPool;
    private ExecutorService notificationExecutor;
    private ScheduledExecutorService timeoutExecutor;

    @AfterEach
    public void tearDown()
    {
        notificationExecutor.shutdownNow();
        timeoutExecutor.shutdownNow();
        queryContext = null;
        taskContext = null;
        pipelineContext = null;
        driverContext = null;
        operatorContext = null;
        memoryPool = null;
    }

    @BeforeEach
    public void setUpTest()
    {
        notificationExecutor = newCachedThreadPool(daemonThreadsNamed("local-query-runner-executor-%s"));
        timeoutExecutor = newScheduledThreadPool(2, daemonThreadsNamed("local-query-runner-driver-timeout-%s"));

        memoryPool = new MemoryPool(memoryPoolSize);
        queryContext = new QueryContext(
                new QueryId("test_query"),
                queryMaxMemory,
                memoryPool,
                new TestingGcMonitor(),
                notificationExecutor,
                DriverYieldScanner.NOOP,
                timeoutExecutor,
                queryMaxSpillSize,
                spillSpaceTracker);
        taskContext = queryContext.addTaskContext(
                new TaskStateMachine(new TaskId(new StageId("test_query", 0), 0, 0), notificationExecutor),
                ImmutableMap.of(),
                testSessionBuilder().build(),
                () -> {},
                true,
                true);
        pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        driverContext = pipelineContext.addDriverContext();
        operatorContext = driverContext.addOperatorContext(1, new PlanNodeId("a"), "test-operator");
    }

    @Test
    public void testOperatorAllocations()
    {
        MemoryTrackingContext operatorMemoryContext = operatorContext.getOperatorMemoryContext();
        LocalMemoryContext userMemory = operatorContext.localUserMemoryContext();
        LocalMemoryContext revocableMemory = operatorContext.localRevocableMemoryContext();
        userMemory.setBytes(100);
        assertOperatorMemoryAllocations(operatorMemoryContext, 100, 0);
        assertOperatorMemoryAllocations(operatorMemoryContext, 100, 0);
        userMemory.setBytes(500);
        assertOperatorMemoryAllocations(operatorMemoryContext, 500, 0);
        userMemory.setBytes(userMemory.getBytes() - 500);
        assertOperatorMemoryAllocations(operatorMemoryContext, 0, 0);
        revocableMemory.setBytes(300);
        assertOperatorMemoryAllocations(operatorMemoryContext, 0, 300);
        assertThatThrownBy(() -> userMemory.setBytes(userMemory.getBytes() - 500))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("bytes cannot be negative");
        operatorContext.destroy();
        assertOperatorMemoryAllocations(operatorMemoryContext, 0, 0);
    }

    @Test
    public void testLocalTotalMemoryLimitExceeded()
    {
        LocalMemoryContext memoryContext = operatorContext.newLocalUserMemoryContext("test");
        memoryContext.setBytes(100);
        assertOperatorMemoryAllocations(operatorContext.getOperatorMemoryContext(), 100, 0);
        memoryContext.setBytes(queryMaxMemory.toBytes());
        assertOperatorMemoryAllocations(operatorContext.getOperatorMemoryContext(), queryMaxMemory.toBytes(), 0);
        assertThatThrownBy(() -> memoryContext.setBytes(queryMaxMemory.toBytes() + 1))
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessage("Query exceeded per-node memory limit of %1$s [Allocated: %1$s, Delta: 1B, Top Consumers: {test=%1$s}]", queryMaxMemory);
    }

    @Test
    public void testLocalAllocations()
    {
        long pipelineLocalAllocation = 1_000_000;
        long taskLocalAllocation = 10_000_000;
        LocalMemoryContext pipelineLocalMemoryContext = pipelineContext.aggregateUserMemoryContext().newLocalMemoryContext("testLocalAllocations");
        pipelineLocalMemoryContext.setBytes(pipelineLocalAllocation);
        assertLocalMemoryAllocations(
                pipelineContext.getPipelineMemoryContext(),
                pipelineLocalAllocation,
                1_000_000);
        LocalMemoryContext taskLocalMemoryContext = taskContext.getTaskMemoryContext().aggregateUserMemoryContext().newLocalMemoryContext("testLocalAllocations");
        taskLocalMemoryContext.setBytes(taskLocalAllocation);
        assertLocalMemoryAllocations(
                taskContext.getTaskMemoryContext(),
                pipelineLocalAllocation + taskLocalAllocation,
                11_000_000);
        assertThat(pipelineContext.getPipelineStats().getUserMemoryReservation().toBytes())
                .describedAs("task level allocations should not be visible at the pipeline level")
                .isEqualTo(pipelineLocalAllocation);
        pipelineLocalMemoryContext.setBytes(pipelineLocalMemoryContext.getBytes() - pipelineLocalAllocation);
        assertLocalMemoryAllocations(
                pipelineContext.getPipelineMemoryContext(),
                taskLocalAllocation,
                0);
        taskLocalMemoryContext.setBytes(taskLocalMemoryContext.getBytes() - taskLocalAllocation);
        assertLocalMemoryAllocations(
                taskContext.getTaskMemoryContext(),
                0,
                0);
    }

    @Test
    public void testStats()
    {
        LocalMemoryContext userMemory = operatorContext.localUserMemoryContext();
        userMemory.setBytes(100_000_000);

        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                100_000_000,
                0);

        // allocate more and check peak memory reservation
        userMemory.setBytes(600_000_000);
        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                600_000_000,
                0);

        userMemory.setBytes(userMemory.getBytes() - 300_000_000);
        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                300_000_000,
                0);

        userMemory.setBytes(userMemory.getBytes() - 300_000_000);
        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                0,
                0);

        operatorContext.destroy();

        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                0,
                0);
    }

    @Test
    public void testRevocableMemoryAllocations()
    {
        LocalMemoryContext userMemory = operatorContext.localUserMemoryContext();
        LocalMemoryContext revocableMemory = operatorContext.localRevocableMemoryContext();
        revocableMemory.setBytes(100_000_000);
        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                0,
                100_000_000);
        userMemory.setBytes(100_000_000);
        revocableMemory.setBytes(200_000_000);
        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                100_000_000,
                200_000_000);
    }

    @Test
    public void testTrySetBytes()
    {
        LocalMemoryContext localMemoryContext = operatorContext.localUserMemoryContext();
        assertThat(localMemoryContext.trySetBytes(100_000_000)).isTrue();
        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                100_000_000,
                0);

        assertThat(localMemoryContext.trySetBytes(200_000_000)).isTrue();
        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                200_000_000,
                0);

        assertThat(localMemoryContext.trySetBytes(100_000_000)).isTrue();
        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                100_000_000,
                0);

        // allocating more than the pool size should fail and we should have the same stats as before
        assertThat(localMemoryContext.trySetBytes(memoryPool.getMaxBytes() + 1)).isFalse();
        assertStats(
                operatorContext.getOperatorStats(),
                driverContext.getDriverStats(),
                pipelineContext.getPipelineStats(),
                taskContext.getTaskStats(),
                100_000_000,
                0);
    }

    @Test
    public void testTrySetZeroBytesFullPool()
    {
        LocalMemoryContext localMemoryContext = operatorContext.localUserMemoryContext();
        // fill up the pool
        TaskId taskId = new TaskId(new StageId("test_query", 0), 0, 0);
        memoryPool.reserve(taskId, "test", memoryPool.getFreeBytes());
        // try to reserve 0 bytes in the full pool
        assertThat(localMemoryContext.trySetBytes(localMemoryContext.getBytes())).isTrue();
    }

    @Test
    public void testDestroy()
    {
        LocalMemoryContext newLocalUserMemoryContext = operatorContext.localUserMemoryContext();
        LocalMemoryContext newLocalRevocableMemoryContext = operatorContext.localRevocableMemoryContext();
        newLocalRevocableMemoryContext.setBytes(200_000);
        newLocalUserMemoryContext.setBytes(400_000);
        assertThat(operatorContext.getOperatorMemoryContext().getUserMemory()).isEqualTo(400_000);
        operatorContext.destroy();
        assertOperatorMemoryAllocations(operatorContext.getOperatorMemoryContext(), 0, 0);
    }

    @Test
    public void testV2QueryContextBudgetWiringAndStockUntouched()
    {
        // Stock queryContext created in setUpTest has no DynamicQueryBudget and preserves 1 MiB guaranteed memory
        assertThat(queryContext.getDynamicQueryBudget()).isEmpty();

        TaskId fillerTask = new TaskId(new StageId("filler", 0), 0, 0);
        assertThat(memoryPool.reserve(fillerTask, "filler", memoryPool.getMaxBytes()).isDone()).isFalse();
        LocalMemoryContext stockLocal = taskContext.aggregateUserMemoryContext().newLocalMemoryContext("stockOp");
        assertThat(stockLocal.setBytes(1024).isDone()).isTrue();
        stockLocal.close();

        // V2 query: guaranteedMemory = 0 so 1 byte blocks when pool is full, shares one budget across V2 tasks
        QueryId v2QueryId = new QueryId("v2_query");
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(1, MEGABYTE).toBytes());
        QueryContext v2Query = new QueryContext(
                v2QueryId,
                DataSize.of(4, MEGABYTE),
                memoryPool,
                new TestingGcMonitor(),
                notificationExecutor,
                DriverYieldScanner.NOOP,
                timeoutExecutor,
                queryMaxSpillSize,
                spillSpaceTracker,
                headroom);
        assertThat(v2Query.getDynamicQueryBudget()).isEmpty();
        assertThat(v2Query.getMaintenanceHeadroom()).isSameAs(headroom);

        TaskContext v2Task1 = v2Query.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(v2QueryId, 0), 0, 0), notificationExecutor),
                ImmutableMap.of(),
                testSessionBuilder().build(),
                () -> {},
                false,
                false,
                BudgetMode.SPILL_AT_BUDGET);
        DynamicQueryBudget budget = v2Query.getDynamicQueryBudget().orElseThrow();
        assertThat(budget.mode()).isEqualTo(SPILL_AT_BUDGET);
        assertThat(budget.budgetBytes()).isEqualTo(DataSize.of(4, MEGABYTE).toBytes());

        TaskContext v2Task2 = v2Query.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(v2QueryId, 1), 0, 0), notificationExecutor),
                ImmutableMap.of(),
                testSessionBuilder().build(),
                () -> {},
                false,
                false,
                BudgetMode.SPILL_AT_BUDGET);
        assertThat(v2Query.getDynamicQueryBudget().orElseThrow()).isSameAs(budget);

        LocalMemoryContext v2Local1 = v2Task1.aggregateUserMemoryContext().newLocalMemoryContext("v2Op1");
        assertThat(v2Local1.setBytes(1).isDone()).isFalse();

        memoryPool.free(fillerTask, "filler", memoryPool.getMaxBytes());

        LocalMemoryContext v2Local2 = v2Task2.aggregateUserMemoryContext().newLocalMemoryContext("v2Op2");
        assertThat(v2Local2.setBytes(2048).isDone()).isTrue();
        assertThat(budget.usedBytes()).isEqualTo(2049);
        assertThat(memoryPool.getInfo().getQueryMemoryReservations().get(v2QueryId)).isEqualTo(2049);
        assertThat(memoryPool.getInfo().getReservedRevocableBytes()).isEqualTo(0);

        v2Query.initializeMemoryLimits(false, 8192);
        assertThat(budget.budgetBytes()).isEqualTo(8192);
        assertThat(budget.hardCapBytes()).isEqualTo(8192);

        v2Local1.close();
        v2Local2.close();
        assertThat(budget.usedBytes()).isEqualTo(0);
    }

    private void assertStats(
            OperatorStats operatorStats,
            DriverStats driverStats,
            PipelineStats pipelineStats,
            TaskStats taskStats,
            long expectedUserMemory,
            long expectedRevocableMemory)
    {
        assertThat(operatorStats.getUserMemoryReservation().toBytes()).isEqualTo(expectedUserMemory);
        assertThat(driverStats.getUserMemoryReservation().toBytes()).isEqualTo(expectedUserMemory);
        assertThat(pipelineStats.getUserMemoryReservation().toBytes()).isEqualTo(expectedUserMemory);
        assertThat(taskStats.userMemoryReservation().toBytes()).isEqualTo(expectedUserMemory);

        assertThat(operatorStats.getRevocableMemoryReservation().toBytes()).isEqualTo(expectedRevocableMemory);
        assertThat(driverStats.getRevocableMemoryReservation().toBytes()).isEqualTo(expectedRevocableMemory);
        assertThat(pipelineStats.getRevocableMemoryReservation().toBytes()).isEqualTo(expectedRevocableMemory);
        assertThat(taskStats.revocableMemoryReservation().toBytes()).isEqualTo(expectedRevocableMemory);
    }

    // the allocations that are done at the operator level are reflected at that level and all the way up to the pools
    private void assertOperatorMemoryAllocations(
            MemoryTrackingContext memoryTrackingContext,
            long expectedUserMemory,
            long expectedRevocableMemory)
    {
        assertThat(memoryTrackingContext.getUserMemory())
                .describedAs("User memory verification failed")
                .isEqualTo(expectedUserMemory);
        assertThat(memoryPool.getReservedBytes())
                .describedAs("Memory pool verification failed")
                .isEqualTo(expectedUserMemory);
        assertThat(memoryTrackingContext.getRevocableMemory())
                .describedAs("Revocable memory verification failed")
                .isEqualTo(expectedRevocableMemory);
    }

    // the local allocations are reflected only at that level and all the way up to the pools
    private void assertLocalMemoryAllocations(
            MemoryTrackingContext memoryTrackingContext,
            long expectedPoolMemory,
            long expectedContextUserMemory)
    {
        assertThat(memoryTrackingContext.getUserMemory())
                .describedAs("User memory verification failed")
                .isEqualTo(expectedContextUserMemory);
        assertThat(memoryPool.getReservedBytes())
                .describedAs("Memory pool verification failed")
                .isEqualTo(expectedPoolMemory);
    }
}
