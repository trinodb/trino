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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.TaskId;
import io.trino.execution.v2.memory.DriverAggregatedMemoryAdapter;
import io.trino.execution.v2.memory.DriverLocalMemoryAdapter;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.SharedMemoryAccount;
import io.trino.execution.v2.memory.V2OperatorMemory;
import io.trino.execution.v2.memory.V2OperatorMemory.Slot;
import io.trino.execution.v2.memory.V2TaskMemory;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldSignal;
import io.trino.operator.OperatorInfo;
import io.trino.operator.PipelineContext;
import io.trino.operator.SpillContext;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import jakarta.annotation.Nullable;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.LongConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public final class ExecutionContext
{
    static final String MEMORY_BUDGET_WAIT_TIME_METRIC = "Memory budget wait time";
    static final String SPILL_HEADROOM_WAIT_TIME_METRIC = "Spill headroom wait time";
    static final String SPILL_IO_WAIT_TIME_METRIC = "Spill I/O wait time";

    private final DriverContext driver;
    private final V2OperatorStats stats;
    private final DriverControl control;
    @Nullable
    private final OperatorChain chain;
    private final SpillRuntime spillRuntime;
    private final DriverMemoryLease memoryLease;
    private final V2OperatorMemory operatorMemory;
    @Nullable
    private LocalMemoryContext localMemory;
    @Nullable
    private AggregatedMemoryContext aggregatedMemory;
    @Nullable
    private Slot emitSlot;
    private long budgetWaitNanos;
    private long headroomWaitNanos;
    private long spillIoWaitNanos;

    @VisibleForTesting
    public ExecutionContext(DriverContext driver, V2OperatorStats stats, DriverControl control)
    {
        this.driver = requireNonNull(driver, "driver is null");
        this.stats = requireNonNull(stats, "stats is null");
        this.control = requireNonNull(control, "control is null");
        this.chain = null;
        this.spillRuntime = SpillRuntime.forTask(driver.getPipelineContext().getTaskContext());
        this.operatorMemory = stats.operatorMemory();
        this.memoryLease = operatorMemory.lease();
    }

    ExecutionContext(DriverContext driver, V2OperatorStats stats, DriverControl control, OperatorChain chain, SpillRuntime spillRuntime)
    {
        this.driver = requireNonNull(driver, "driver is null");
        this.stats = requireNonNull(stats, "stats is null");
        this.control = requireNonNull(control, "control is null");
        this.chain = requireNonNull(chain, "chain is null");
        this.spillRuntime = requireNonNull(spillRuntime, "spillRuntime is null");
        this.operatorMemory = stats.operatorMemory();
        this.memoryLease = operatorMemory.lease();
    }

    public V2OperatorStats stats()
    {
        return stats;
    }

    public DriverControl control()
    {
        return control;
    }

    DriverContext driverContext()
    {
        return driver;
    }

    PipelineContext pipelineContext()
    {
        return driver.getPipelineContext();
    }

    TaskContext taskContext()
    {
        return driver.getPipelineContext().getTaskContext();
    }

    public Session session()
    {
        return driver.getSession();
    }

    public TaskId taskId()
    {
        return driver.getTaskId();
    }

    public QueryId queryId()
    {
        return driver.getTaskId().queryId();
    }

    public DriverYieldSignal yieldSignal()
    {
        return driver.getYieldSignal();
    }

    public ScheduledExecutorService timeoutExecutor()
    {
        return driver.getTimeoutExecutor();
    }

    public Optional<DynamicQueryBudget> dynamicQueryBudget()
    {
        return driver.getPipelineContext().getTaskContext().getQueryContext().getDynamicQueryBudget();
    }

    public int operatorId()
    {
        return stats.operatorId();
    }

    public String operatorType()
    {
        return stats.operatorType();
    }

    public SpillContext newLocalSpillContext()
    {
        return stats.newLocalSpillContext();
    }

    public UncheckedCloseable onIdle(Duration period, Runnable hook)
    {
        return control.onIdle(stats, period, hook);
    }

    public void setLatestMetrics(Metrics metrics)
    {
        stats.setLatestMetrics(metrics);
    }

    public void mergeLatestMetrics(Metrics metrics)
    {
        stats.mergeLatestMetrics(metrics);
    }

    public void setLatestConnectorMetrics(Metrics metrics)
    {
        stats.setLatestConnectorMetrics(metrics);
    }

    public void setPipelineOperatorMetricsSupplier(Supplier<Metrics> metricsSupplier)
    {
        driver.getPipelineContext().setPipelineOperatorMetricsSupplier(stats.operatorId(), metricsSupplier);
    }

    public void setPipelineOperatorInfoSupplier(Supplier<? extends OperatorInfo> infoSupplier)
    {
        driver.getPipelineContext().setPipelineOperatorInfoSupplier(stats.operatorId(), infoSupplier);
    }

    public void setInfoSupplier(Supplier<? extends OperatorInfo> infoSupplier)
    {
        stats.setInfoSupplier(infoSupplier);
    }

    public void recordProcessedInput(long sizeInBytes, long positions)
    {
        stats.recordProcessedInput(sizeInBytes, positions);
    }

    public void recordOutput(long sizeInBytes, long positions)
    {
        stats.recordOutput(sizeInBytes, positions);
    }

    public void recordNetworkInput(long sizeInBytes, long positions)
    {
        stats.recordNetworkInput(sizeInBytes, positions);
    }

    public void recordPhysicalInputWithTiming(long sizeInBytes, long positions, long readNanos)
    {
        stats.recordPhysicalInputWithTiming(sizeInBytes, positions, readNanos);
    }

    public void recordDynamicFilterSplitProcessed(long dynamicFilterSplits)
    {
        stats.recordDynamicFilterSplitProcessed(dynamicFilterSplits);
    }

    public void recordWriterInputDataSize(long sizeInBytes)
    {
        stats.recordWriterInputDataSize(sizeInBytes);
    }

    public void recordPhysicalWrittenData(long sizeInBytes)
    {
        stats.recordPhysicalWrittenData(sizeInBytes);
    }

    /// Count spill that takes no local spill space. A [SpillContext] counts what it reserves.
    public void recordSpilledData(long sizeInBytes)
    {
        stats.recordSpilledData(sizeInBytes);
    }

    DriverMemoryLease memoryLease()
    {
        return memoryLease;
    }

    V2OperatorMemory operatorMemory()
    {
        return operatorMemory;
    }

    public LocalMemoryContext localMemoryContext()
    {
        if (localMemory == null) {
            localMemory = new DriverLocalMemoryAdapter(memoryLease, operatorMemory.primarySlot(stats.operatorType()));
        }
        return localMemory;
    }

    public LocalMemoryContext newLocalMemoryContext(String allocationTag)
    {
        return new DriverLocalMemoryAdapter(memoryLease, operatorMemory.allocateSlot(allocationTag));
    }

    public AggregatedMemoryContext newAggregatedMemoryContext()
    {
        return new DriverAggregatedMemoryAdapter(memoryLease, operatorMemory, this::waitForMemory);
    }

    public AggregatedMemoryContext aggregateMemoryContext()
    {
        if (aggregatedMemory == null) {
            aggregatedMemory = newAggregatedMemoryContext();
        }
        return aggregatedMemory;
    }

    public LocalMemoryContext newSharedMemoryContext(String allocationTag)
    {
        V2TaskMemory taskMemory = requireNonNull(driver.getPipelineContext().getTaskContext().getV2TaskMemory(), "V2 task is missing attached V2TaskMemory");
        return taskMemory.newSharedAccount(allocationTag);
    }

    LocalMemoryContext newOperatorSharedMemoryContext(String allocationTag)
    {
        V2TaskMemory taskMemory = requireNonNull(driver.getPipelineContext().getTaskContext().getV2TaskMemory(), "V2 task is missing attached V2TaskMemory");
        SharedMemoryAccount account = taskMemory.newSharedAccount(allocationTag);
        operatorMemory.attachSharedAccount(account);
        return account;
    }

    public boolean isWaitingForMemory()
    {
        return operatorMemory.isWaitingForMemory();
    }

    ListenableFuture<Void> memoryBlockedFuture()
    {
        return operatorMemory.blockedFuture();
    }

    void flushMemory()
    {
        memoryLease.trimToExact();
        control.flushMemory();
    }

    /// Register at most once per operator, during binding. A successful proof
    /// permanently stops input through this operator, including its finish.
    /// Leave the proof pending while input is needed. The driver propagates
    /// failure or cancellation when it checks the proof and owns deregistration.
    /// Standalone operators without a driver retain their synchronous path.
    public void pruneInputWhen(ListenableFuture<Void> proof)
    {
        requireNonNull(proof, "proof is null");
        if (chain != null) {
            chain.pruneInputWhen(this, proof);
        }
    }

    /**
     * Give the driver a chance to pause within long computations and before
     * irreversible effects. A paused call keeps its stack and memory charges.
     */
    public void checkpoint()
    {
        control.checkpoint();
        if (chain != null) {
            chain.checkInput();
        }
    }

    public void await(ListenableFuture<?> future, BlockedReason reason)
    {
        InputPruning pruning = chain == null ? null : chain.activePruning();
        long parkedBefore = control.parkedNanos();
        try {
            if (pruning != null) {
                control.await(future, reason, pruning);
            }
            else {
                control.await(future, reason);
            }
        }
        finally {
            stats.recordBlocked(control.parkedNanos() - parkedBefore);
        }
    }

    /**
     * Wait for a connector or processor future as a wakeup signal only, leaving
     * its result or failure for the caller's next poll to handle.
     */
    void awaitCompletion(CompletableFuture<?> future, BlockedReason reason)
    {
        if (future.isDone()) {
            checkpoint();
            return;
        }
        SettableFuture<Void> ready = SettableFuture.create();
        future.whenComplete((_, _) -> ready.set(null));
        await(ready, reason);
    }

    /**
     * Wait for an exchange input future as a wakeup signal only, leaving its
     * failure for the caller's next poll to handle.
     */
    void awaitCompletion(ListenableFuture<?> future, BlockedReason reason)
    {
        if (future.isDone()) {
            checkpoint();
            return;
        }
        SettableFuture<Void> ready = SettableFuture.create();
        future.addListener(() -> ready.set(null), directExecutor());
        await(ready, reason);
    }

    public void observe(ListenableFuture<?> future)
    {
        control.observe(future);
    }

    public void waitForMemory()
    {
        waitForMemory(operatorMemory.blockedFuture());
    }

    void waitForMemory(ListenableFuture<Void> blocked)
    {
        awaitQueryMemory(blocked, "query memory");
    }

    /// Wait for spill IO without running pressure or reclaim hooks. Permitted
    /// while holding a maintenance headroom ticket.
    public void awaitSpillIo(ListenableFuture<?> future)
    {
        awaitMaintenance(future, nanos -> spillIoWaitNanos += nanos);
    }

    void awaitHeadroom(ListenableFuture<?> future)
    {
        awaitMaintenance(future, nanos -> headroomWaitNanos += nanos);
    }

    private void awaitMaintenance(ListenableFuture<?> future, LongConsumer recordParkedNanos)
    {
        requireNonNull(future, "future is null");
        InputPruning pruning = chain == null ? null : chain.activePruning();
        if (future.isDone()) {
            control.awaitMaintenance(future, pruning);
            return;
        }
        long parkedBefore = control.maintenanceParkedNanos();
        long startNanos = parkedBefore < 0 ? System.nanoTime() : 0;
        try {
            control.awaitMaintenance(future, pruning);
        }
        finally {
            long parkedNanos = parkedBefore >= 0
                    ? control.maintenanceParkedNanos() - parkedBefore
                    : System.nanoTime() - startNanos;
            recordParkedNanos.accept(parkedNanos);
            stats.recordBlocked(parkedNanos);
        }
    }

    /// At source intake between batches, pause while the query is evacuated
    /// (budget == 0). Never called while holding a borrowed batch or headroom.
    boolean pauseIfEvacuated(Runnable beforeWait)
    {
        return spillRuntime.isPaused() && pauseUntilAllowedToGrow(beforeWait);
    }

    /// At producer intake between batches, pause while the query is evacuated
    /// (budget == 0) or over its budget with reclaimable or actively reclaiming
    /// memory. Never called by a consumer that feeds a draining or spilling
    /// operator, and never called while holding maintenance headroom.
    boolean pauseIfOverBudget(Runnable beforeWait)
    {
        return spillRuntime.isPausedOrOverBudget() && pauseUntilAllowedToGrow(beforeWait);
    }

    private boolean pauseUntilAllowedToGrow(Runnable beforeWait)
    {
        ListenableFuture<Void> allowed = spillRuntime.whenAllowedToGrow();
        if (!allowed.isDone()) {
            beforeWait.run();
        }
        awaitBudgetGrowth(allowed);
        return true;
    }

    void awaitBudgetGrowth(ListenableFuture<Void> allowed)
    {
        awaitQueryMemory(allowed, "budget growth");
    }

    private void awaitQueryMemory(ListenableFuture<Void> future, String waitingFor)
    {
        requireNonNull(future, "future is null");
        if (future.isDone()) {
            if (control.isHoldingHeadroom()) {
                control.checkpoint();
                return;
            }
            await(future, MEMORY);
            return;
        }
        checkState(!control.isHoldingHeadroom(), "Cannot wait for %s while holding maintenance headroom", waitingFor);
        long parkedBefore = control.memoryParkedNanos();
        long startNanos = parkedBefore < 0 ? System.nanoTime() : 0;
        try {
            await(future, MEMORY);
        }
        finally {
            budgetWaitNanos += parkedBefore >= 0
                    ? control.memoryParkedNanos() - parkedBefore
                    : System.nanoTime() - startNanos;
        }
    }

    SpillRuntime spillRuntime()
    {
        return spillRuntime;
    }

    void publishWaitMetrics()
    {
        if (budgetWaitNanos == 0 && headroomWaitNanos == 0 && spillIoWaitNanos == 0) {
            return;
        }
        ImmutableMap.Builder<String, Metric<?>> builder = ImmutableMap.builder();
        if (budgetWaitNanos > 0) {
            builder.put(MEMORY_BUDGET_WAIT_TIME_METRIC, new DurationTiming(new Duration(budgetWaitNanos, NANOSECONDS)));
        }
        if (headroomWaitNanos > 0) {
            builder.put(SPILL_HEADROOM_WAIT_TIME_METRIC, new DurationTiming(new Duration(headroomWaitNanos, NANOSECONDS)));
        }
        if (spillIoWaitNanos > 0) {
            builder.put(SPILL_IO_WAIT_TIME_METRIC, new DurationTiming(new Duration(spillIoWaitNanos, NANOSECONDS)));
        }
        stats.mergeLatestMetrics(new Metrics(builder.buildOrThrow()));
    }

    /// Deliver an independent, stable page. Use emitPage directly if the
    /// storage is already charged, or emit a Batch for reusable storage.
    public boolean emitOwned(OperatorOutput output, Page page)
    {
        return emitOwned(output, page, page.getRetainedSizeInBytes());
    }

    boolean emitCopy(Predicate<Page> output, Batch input)
    {
        checkState(!control.isHoldingHeadroom(), "Cannot emit output while holding maintenance headroom");
        // The producer may have other live storage, including reader blocks
        // charged during resolution. Change only this copy's share.
        Slot slot = emitSlot();

        class Reservation
        {
            private long bytes;

            private void reserve(long size)
            {
                memoryLease.updateSlot(slot, slot.bytesOpaque() + (size - bytes));
                bytes = size;
                waitForMemory();
            }
        }

        var reservation = new Reservation();
        try {
            // Page consumers and stock containers sum retained bytes per channel,
            // so emitCopy must keep output leaves independent across channels.
            Page page = input.copyPage(reservation::reserve, false).page();
            reservation.reserve(page.getRetainedSizeInBytes());
            return output.test(page);
        }
        finally {
            if (reservation.bytes != 0) {
                memoryLease.updateSlot(slot, slot.bytesOpaque() - reservation.bytes);
            }
        }
    }

    /**
     * Charge newly materialized storage through synchronous delivery, including
     * waits for memory and output credit. The input owner keeps borrowed blocks
     * charged. Use output.emit directly when forwarding a borrowed batch.
     */
    boolean emitOwned(OperatorOutput output, Page page, long ownedBytes)
    {
        checkState(!control.isHoldingHeadroom(), "Cannot emit output while holding maintenance headroom");
        checkArgument(ownedBytes >= 0, "ownedBytes is negative");
        Slot slot = emitSlot();
        memoryLease.updateSlot(slot, slot.bytesOpaque() + ownedBytes);
        try {
            waitForMemory();
            return output.emitPage(page);
        }
        finally {
            memoryLease.updateSlot(slot, slot.bytesOpaque() - ownedBytes);
        }
    }

    // Separate from the local context, whose absolute charge a hook can replace during an emit
    private Slot emitSlot()
    {
        if (emitSlot == null) {
            emitSlot = operatorMemory.emitSlot(stats.operatorType());
        }
        return emitSlot;
    }
}
