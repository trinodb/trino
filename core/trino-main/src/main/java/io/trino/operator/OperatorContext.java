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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.memory.QueryContextVisitor;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.MemoryTrackingContext;
import io.trino.operator.OperationTimer.OperationTiming;
import io.trino.operator.ResourceUsageTimeSeriesRecorder.ResourceUsageTimeSeriesSnapshot;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.operator.BlockedReason.WAITING_FOR_MEMORY;
import static io.trino.operator.Operator.NOT_BLOCKED;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.lang.Math.max;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Contains information about {@link Operator} execution.
 * <p>
 * Not thread-safe. Only revocable-memory-related operations are thread-safe.
 */
public class OperatorContext
{
    @VisibleForTesting
    static final String INPUT_ROWS_DISTRIBUTION_METRIC = "Input rows distribution";
    @VisibleForTesting
    static final String CPU_TIME_DISTRIBUTION_METRIC = "CPU time distribution (s)";
    @VisibleForTesting
    static final String SCHEDULED_TIME_DISTRIBUTION_METRIC = "Scheduled time distribution (s)";
    @VisibleForTesting
    static final String RESOURCE_USAGE_TIME_SERIES_METRIC = "CPU and scheduled time usage over time";

    private static final SettableFuture<Void> COMPLETED_MEMORY_FUTURE = createCompletedMemoryFuture();

    private final int operatorId;
    private final PlanNodeId planNodeId;
    private final Optional<PlanNodeId> sourceId;
    private final String operatorType;
    private final DriverContext driverContext;
    private final Executor executor;

    private final AtomicLong physicalInputDataSize = new AtomicLong();
    private final AtomicLong physicalInputPositions = new AtomicLong();
    private final AtomicLong physicalInputReadTimeNanos = new AtomicLong();

    private final AtomicLong internalNetworkInputDataSize = new AtomicLong();
    private final AtomicLong internalNetworkPositions = new AtomicLong();

    private final ResourceUsageTimeSeriesRecorder cpuTimeSeriesRecorder = new ResourceUsageTimeSeriesRecorder();
    private final OperationTiming addInputTiming = new OperationTiming(cpuTimeSeriesRecorder);
    private final AtomicLong inputDataSize = new AtomicLong();
    private final AtomicLong inputPositions = new AtomicLong();

    private final OperationTiming getOutputTiming = new OperationTiming(cpuTimeSeriesRecorder);
    private final AtomicLong outputDataSize = new AtomicLong();
    private final AtomicLong outputPositions = new AtomicLong();

    private final AtomicLong dynamicFilterSplitsProcessed = new AtomicLong();
    private final AtomicReference<Metrics> metrics = new AtomicReference<>(Metrics.EMPTY);  // this is not incremental, but gets overwritten by the latest value.
    private final AtomicReference<Metrics> connectorMetrics = new AtomicReference<>(Metrics.EMPTY); // this is not incremental, but gets overwritten by the latest value.

    private final AtomicLong writerInputDataSize = new AtomicLong();
    private final AtomicLong physicalWrittenDataSize = new AtomicLong();

    private final AtomicReference<SettableFuture<Void>> memoryFuture;
    private final AtomicReference<SettableFuture<Void>> revocableMemoryFuture;
    private final AtomicReference<BlockedMonitor> blockedMonitor = new AtomicReference<>();
    private final AtomicLong blockedWallNanos = new AtomicLong();

    private final OperationTiming finishTiming = new OperationTiming(cpuTimeSeriesRecorder);

    private final OperatorSpillContext spillContext;
    private final AtomicReference<Supplier<? extends OperatorInfo>> infoSupplier = new AtomicReference<>();

    private final AtomicLong peakUserMemoryReservation = new AtomicLong();
    private final AtomicLong peakRevocableMemoryReservation = new AtomicLong();

    @GuardedBy("this")
    private boolean memoryRevokingRequested;

    @Nullable
    @GuardedBy("this")
    private Runnable memoryRevocationRequestListener;

    private final MemoryTrackingContext operatorMemoryContext;
    private final AggregatedMemoryContext aggregateUserMemoryContext;
    private final AggregatedMemoryContext aggregateRevocableMemoryContext;
    private final LocalMemoryContext localUserMemoryContext;
    private final LocalMemoryContext localRevocableMemoryContext;

    public OperatorContext(
            int operatorId,
            PlanNodeId planNodeId,
            Optional<PlanNodeId> sourceId,
            String operatorType,
            DriverContext driverContext,
            Executor executor,
            MemoryTrackingContext operatorMemoryContext)
    {
        checkArgument(operatorId >= 0, "operatorId is negative");
        this.operatorId = operatorId;
        this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
        this.sourceId = requireNonNull(sourceId, "sourceId is null");
        this.operatorType = requireNonNull(operatorType, "operatorType is null");
        this.driverContext = requireNonNull(driverContext, "driverContext is null");
        this.spillContext = new OperatorSpillContext(this.driverContext);
        this.executor = requireNonNull(executor, "executor is null");
        this.memoryFuture = new AtomicReference<>(COMPLETED_MEMORY_FUTURE);
        this.revocableMemoryFuture = new AtomicReference<>(COMPLETED_MEMORY_FUTURE);
        this.operatorMemoryContext = requireNonNull(operatorMemoryContext, "operatorMemoryContext is null");
        this.aggregateUserMemoryContext = new InternalAggregatedMemoryContext(operatorMemoryContext.aggregateUserMemoryContext(), memoryFuture, this::updatePeakMemoryReservations, false);
        this.aggregateRevocableMemoryContext = new InternalAggregatedMemoryContext(operatorMemoryContext.aggregateRevocableMemoryContext(), revocableMemoryFuture, this::updatePeakMemoryReservations, false);
        this.localUserMemoryContext = new InternalLocalMemoryContext(operatorMemoryContext.aggregateUserMemoryContext().newLocalMemoryContext(operatorType), memoryFuture, this::updatePeakMemoryReservations, false);
        this.localRevocableMemoryContext = new InternalLocalMemoryContext(operatorMemoryContext.aggregateRevocableMemoryContext().newLocalMemoryContext(operatorType), revocableMemoryFuture, this::updatePeakMemoryReservations, false);
    }

    public int getOperatorId()
    {
        return operatorId;
    }

    public String getOperatorType()
    {
        return operatorType;
    }

    public DriverContext getDriverContext()
    {
        return driverContext;
    }

    public Session getSession()
    {
        return driverContext.getSession();
    }

    void recordAddInput(OperationTimer operationTimer, Page page)
    {
        operationTimer.recordOperationComplete(addInputTiming);
        if (page != null) {
            inputDataSize.getAndAdd(page.getSizeInBytes());
            inputPositions.getAndAdd(page.getPositionCount());
        }
    }

    /**
     * Record the amount of physical bytes that were read by an operator and
     * the time it took to read the data. This metric is valid only for source operators.
     */
    public void recordPhysicalInputWithTiming(long sizeInBytes, long positions, long readNanos)
    {
        checkArgument(sizeInBytes >= 0, "sizeInBytes is negative (%s)", sizeInBytes);
        checkArgument(positions >= 0, "positions is negative (%s)", positions);
        checkArgument(readNanos >= 0, "readNanos is negative (%s)", readNanos);
        physicalInputDataSize.getAndAdd(sizeInBytes);
        physicalInputPositions.getAndAdd(positions);
        physicalInputReadTimeNanos.getAndAdd(readNanos);
    }

    /**
     * Record the amount of network bytes that were read by an operator.
     * This metric is valid only for source operators.
     */
    public void recordNetworkInput(long sizeInBytes, long positions)
    {
        checkArgument(sizeInBytes >= 0, "sizeInBytes is negative (%s)", sizeInBytes);
        checkArgument(positions >= 0, "positions is negative (%s)", positions);
        internalNetworkInputDataSize.getAndAdd(sizeInBytes);
        internalNetworkPositions.getAndAdd(positions);
    }

    /**
     * Record the size in bytes of input blocks that were processed by an operator.
     * This metric is valid only for source operators.
     */
    public void recordProcessedInput(long sizeInBytes, long positions)
    {
        checkArgument(sizeInBytes >= 0, "sizeInBytes is negative (%s)", sizeInBytes);
        checkArgument(positions >= 0, "positions is negative (%s)", positions);
        inputDataSize.getAndAdd(sizeInBytes);
        inputPositions.getAndAdd(positions);
    }

    void recordGetOutput(OperationTimer operationTimer, Page page)
    {
        operationTimer.recordOperationComplete(getOutputTiming);
        if (page != null) {
            outputDataSize.getAndAdd(page.getSizeInBytes());
            outputPositions.getAndAdd(page.getPositionCount());
        }
    }

    public void recordOutput(long sizeInBytes, long positions)
    {
        checkArgument(sizeInBytes >= 0, "sizeInBytes is negative (%s)", sizeInBytes);
        checkArgument(positions >= 0, "positions is negative (%s)", positions);
        outputDataSize.getAndAdd(sizeInBytes);
        outputPositions.getAndAdd(positions);
    }

    public void recordDynamicFilterSplitProcessed(long dynamicFilterSplits)
    {
        dynamicFilterSplitsProcessed.getAndAdd(dynamicFilterSplits);
    }

    /**
     * Overwrites the metrics with the latest one.
     *
     * @param metrics Latest operator's metrics.
     */
    public void setLatestMetrics(Metrics metrics)
    {
        this.metrics.set(metrics);
    }

    public void setLatestConnectorMetrics(Metrics metrics)
    {
        this.connectorMetrics.set(metrics);
    }

    /**
     * Sets the supplier of the metrics of state shared by all instances of this operator in the pipeline. Only the
     * first supplier registered for the operator in the pipeline is kept. The pipeline pulls the metrics whenever its
     * stats are collected, so they are visible while the operators run.
     */
    public void setPipelineOperatorMetricsSupplier(Supplier<Metrics> metricsSupplier)
    {
        driverContext.getPipelineContext().setPipelineOperatorMetricsSupplier(operatorId, metricsSupplier);
    }

    /**
     * Sets the supplier of the info of state shared by all instances of this operator in the pipeline. Only the first
     * supplier registered for the operator in the pipeline is kept, and the info it supplies replaces the info merged
     * from the drivers.
     */
    public void setPipelineOperatorInfoSupplier(Supplier<? extends OperatorInfo> infoSupplier)
    {
        driverContext.getPipelineContext().setPipelineOperatorInfoSupplier(operatorId, infoSupplier);
    }

    public void recordWriterInputDataSize(long sizeInBytes)
    {
        writerInputDataSize.getAndAdd(sizeInBytes);
    }

    public void recordPhysicalWrittenData(long sizeInBytes)
    {
        physicalWrittenDataSize.getAndAdd(sizeInBytes);
    }

    public void recordBlocked(ListenableFuture<Void> blocked)
    {
        requireNonNull(blocked, "blocked is null");

        BlockedMonitor monitor = new BlockedMonitor();

        BlockedMonitor oldMonitor = blockedMonitor.getAndSet(monitor);
        if (oldMonitor != null) {
            oldMonitor.run();
        }

        blocked.addListener(monitor, executor);
        // Do not register blocked with driver context.  The driver handles this directly.
    }

    void recordFinish(OperationTimer operationTimer)
    {
        operationTimer.recordOperationComplete(finishTiming);
    }

    public ListenableFuture<Void> isWaitingForMemory()
    {
        return memoryFuture.get();
    }

    public ListenableFuture<Void> isWaitingForRevocableMemory()
    {
        return revocableMemoryFuture.get();
    }

    // caller should close this context as it's a new context
    public LocalMemoryContext newLocalUserMemoryContext(String allocationTag)
    {
        return aggregateUserMemoryContext.newLocalMemoryContext(allocationTag);
    }

    // caller shouldn't close this context as it's managed by the OperatorContext
    public LocalMemoryContext localUserMemoryContext()
    {
        return localUserMemoryContext;
    }

    // caller shouldn't close this context as it's managed by the OperatorContext
    public LocalMemoryContext localRevocableMemoryContext()
    {
        return localRevocableMemoryContext;
    }

    // caller shouldn't close this context as it's managed by the OperatorContext
    public AggregatedMemoryContext aggregateUserMemoryContext()
    {
        return aggregateUserMemoryContext;
    }

    // caller shouldn't close this context as it's managed by the OperatorContext
    public AggregatedMemoryContext aggregateRevocableMemoryContext()
    {
        return aggregateRevocableMemoryContext;
    }

    // caller should close this context as it's a new context
    public AggregatedMemoryContext newAggregateUserMemoryContext()
    {
        return aggregateUserMemoryContext.newAggregatedMemoryContext();
    }

    // listen to all memory allocations and update the peak memory reservations accordingly
    private void updatePeakMemoryReservations()
    {
        long userMemory = operatorMemoryContext.getUserMemory();
        long revocableMemory = operatorMemoryContext.getRevocableMemory();
        if (userMemory > peakUserMemoryReservation.get()) {
            peakUserMemoryReservation.accumulateAndGet(userMemory, Math::max);
        }
        if (revocableMemory > peakRevocableMemoryReservation.get()) {
            peakRevocableMemoryReservation.accumulateAndGet(revocableMemory, Math::max);
        }
    }

    public long getReservedRevocableBytes()
    {
        return operatorMemoryContext.getRevocableMemory();
    }

    private static void updateMemoryFuture(ListenableFuture<Void> memoryPoolFuture, AtomicReference<SettableFuture<Void>> targetFutureReference)
    {
        if (!memoryPoolFuture.isDone()) {
            SettableFuture<Void> currentMemoryFuture = targetFutureReference.get();
            while (currentMemoryFuture.isDone()) {
                SettableFuture<Void> settableFuture = SettableFuture.create();
                // We can't replace one that's not done, because the task may be blocked on that future
                if (targetFutureReference.compareAndSet(currentMemoryFuture, settableFuture)) {
                    currentMemoryFuture = settableFuture;
                }
                else {
                    currentMemoryFuture = targetFutureReference.get();
                }
            }

            SettableFuture<Void> finalMemoryFuture = currentMemoryFuture;
            // Create a new future, so that this operator can un-block before the pool does, if it's moved to a new pool
            memoryPoolFuture.addListener(() -> finalMemoryFuture.set(null), directExecutor());
        }
    }

    public void destroy()
    {
        // reset memory revocation listener so that OperatorContext doesn't hold any references to Driver instance
        synchronized (this) {
            memoryRevocationRequestListener = null;
        }
        // memoize the result of and then clear any reference to the original suppliers (which might otherwise retain operators or other large objects)
        Supplier<? extends OperatorInfo> infoSupplier = this.infoSupplier.get();
        if (infoSupplier != null) {
            OperatorInfo info = infoSupplier.get();
            this.infoSupplier.set(info == null ? null : Suppliers.ofInstance(info));
        }

        try (var closer = UncheckedCloser.create()) {
            closer.register(operatorMemoryContext.aggregateUserMemoryContext()::close);
            closer.register(operatorMemoryContext.aggregateRevocableMemoryContext()::close);
        }

        if (operatorMemoryContext.getUserMemory() != 0) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, format("Operator %s has non-zero user memory (%d bytes) after destroy()", this, operatorMemoryContext.getUserMemory()));
        }

        if (operatorMemoryContext.getRevocableMemory() != 0) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, format("Operator %s has non-zero revocable memory (%d bytes) after destroy()", this, operatorMemoryContext.getRevocableMemory()));
        }
    }

    public SpillContext getSpillContext()
    {
        return spillContext;
    }

    public synchronized boolean isMemoryRevokingRequested()
    {
        return memoryRevokingRequested;
    }

    /**
     * Returns how much revocable memory will be revoked by the operator
     */
    public long requestMemoryRevoking()
    {
        long revokedMemory = 0L;
        Runnable listener = null;
        synchronized (this) {
            if (!isMemoryRevokingRequested() && operatorMemoryContext.getRevocableMemory() > 0) {
                memoryRevokingRequested = true;
                revokedMemory = operatorMemoryContext.getRevocableMemory();
                listener = memoryRevocationRequestListener;
            }
        }
        if (listener != null) {
            runListener(listener);
        }
        return revokedMemory;
    }

    public synchronized void resetMemoryRevokingRequested()
    {
        memoryRevokingRequested = false;
    }

    public void setMemoryRevocationRequestListener(Runnable listener)
    {
        requireNonNull(listener, "listener is null");

        boolean shouldNotify;
        synchronized (this) {
            checkState(memoryRevocationRequestListener == null, "listener already set");
            memoryRevocationRequestListener = listener;
            shouldNotify = memoryRevokingRequested;
        }
        // if memory revoking is requested immediately run the listener
        if (shouldNotify) {
            runListener(listener);
        }
    }

    private static void runListener(Runnable listener)
    {
        requireNonNull(listener, "listener is null");
        try {
            listener.run();
        }
        catch (RuntimeException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Exception while running the listener", e);
        }
    }

    public void setInfoSupplier(Supplier<? extends OperatorInfo> infoSupplier)
    {
        requireNonNull(infoSupplier, "infoSupplier is null");
        this.infoSupplier.set(infoSupplier);
    }

    public long getInputDataSize()
    {
        return inputDataSize.get();
    }

    public long getInputPositions()
    {
        return inputPositions.get();
    }

    public long getOutputDataSize()
    {
        return outputDataSize.get();
    }

    public long getOutputPositions()
    {
        return outputPositions.get();
    }

    public long getWriterInputDataSize()
    {
        return writerInputDataSize.get();
    }

    public long getPhysicalWrittenDataSize()
    {
        return physicalWrittenDataSize.get();
    }

    long getPhysicalInputDataSize()
    {
        return physicalInputDataSize.get();
    }

    long getPhysicalInputPositions()
    {
        return physicalInputPositions.get();
    }

    long getPhysicalInputReadTimeNanos()
    {
        return physicalInputReadTimeNanos.get();
    }

    long getInternalNetworkInputDataSize()
    {
        return internalNetworkInputDataSize.get();
    }

    long getInternalNetworkPositions()
    {
        return internalNetworkPositions.get();
    }

    long getBlockedWallNanos()
    {
        return blockedWallNanos.get();
    }

    long getSpilledBytes()
    {
        return spillContext.getSpilledBytes();
    }

    @Nullable
    BlockedReason getBlockedReason()
    {
        return memoryFuture.get().isDone() ? null : WAITING_FOR_MEMORY;
    }

    OperatorStatsSummary createStatsSummary(int stageId, int pipelineId)
    {
        return new OperatorStatsSummary(stageId, pipelineId, operatorId, planNodeId, sourceId, operatorType);
    }

    void addStatsTo(OperatorStatsSummary summary, long blockedWallNanos)
    {
        Supplier<? extends OperatorInfo> infoSupplier = this.infoSupplier.get();
        OperatorInfo info = infoSupplier != null ? infoSupplier.get() : null;
        ResourceUsageTimeSeriesSnapshot timeSeriesSnapshot = cpuTimeSeriesRecorder.snapshot();

        summary.add(
                operatorType,
                addInputTiming.getCalls(),
                addInputTiming.getWallNanos(),
                addInputTiming.getCpuNanos(),
                physicalInputDataSize.get(),
                physicalInputPositions.get(),
                physicalInputReadTimeNanos.get(),
                internalNetworkInputDataSize.get(),
                internalNetworkPositions.get(),
                inputDataSize.get(),
                inputPositions.get(),
                getOutputTiming.getCalls(),
                getOutputTiming.getWallNanos(),
                getOutputTiming.getCpuNanos(),
                outputDataSize.get(),
                outputPositions.get(),
                dynamicFilterSplitsProcessed.get(),
                metrics.get(),
                connectorMetrics.get(),
                timeSeriesSnapshot,
                physicalWrittenDataSize.get(),
                blockedWallNanos,
                finishTiming.getCalls(),
                finishTiming.getWallNanos(),
                finishTiming.getCpuNanos(),
                operatorMemoryContext.getUserMemory(),
                getReservedRevocableBytes(),
                peakUserMemoryReservation.get(),
                peakRevocableMemoryReservation.get(),
                spillContext.getSpilledBytes(),
                Optional.ofNullable(getBlockedReason()),
                info);
    }

    @Override
    public String toString()
    {
        return format("%s-%s", operatorType, planNodeId);
    }

    public <C, R> R accept(QueryContextVisitor<C, R> visitor, C context)
    {
        return visitor.visitOperatorContext(this, context);
    }

    public OperatorStats getOperatorStats()
    {
        Supplier<? extends OperatorInfo> infoSupplier = this.infoSupplier.get();
        OperatorInfo info = infoSupplier != null ? infoSupplier.get() : null;

        long inputPositionsCount = inputPositions.get();
        long addInputWallNanos = addInputTiming.getWallNanos();
        long addInputCpuNanos = addInputTiming.getCpuNanos();
        long getOutputWallNanos = getOutputTiming.getWallNanos();
        long getOutputCpuNanos = getOutputTiming.getCpuNanos();
        long finishWallNanos = finishTiming.getWallNanos();
        long finishCpuNanos = finishTiming.getCpuNanos();

        return new OperatorStats(
                driverContext.getTaskId().stageId().id(),
                driverContext.getPipelineContext().getPipelineId(),
                operatorId,
                planNodeId,
                sourceId,
                operatorType,

                1,

                addInputTiming.getCalls(),
                new Duration(addInputWallNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(addInputCpuNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                DataSize.ofBytes(physicalInputDataSize.get()),
                physicalInputPositions.get(),
                new Duration(physicalInputReadTimeNanos.get(), NANOSECONDS).convertToMostSuccinctTimeUnit(),
                DataSize.ofBytes(internalNetworkInputDataSize.get()),
                internalNetworkPositions.get(),
                DataSize.ofBytes(inputDataSize.get()),
                inputPositionsCount,
                (double) inputPositionsCount * inputPositionsCount,

                getOutputTiming.getCalls(),
                new Duration(getOutputWallNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(getOutputCpuNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                DataSize.ofBytes(outputDataSize.get()),
                outputPositions.get(),

                dynamicFilterSplitsProcessed.get(),
                mergeWithStandardMetrics(
                        metrics.get(),
                        TDigestHistogram.fromValue(inputPositionsCount),
                        TDigestHistogram.fromValue((addInputCpuNanos + getOutputCpuNanos + finishCpuNanos) / OperatorStatsSummary.NANOS_PER_SECOND),
                        TDigestHistogram.fromValue((addInputWallNanos + getOutputWallNanos + finishWallNanos) / OperatorStatsSummary.NANOS_PER_SECOND),
                        cpuTimeSeriesRecorder.snapshot()),
                connectorMetrics.get(),
                Metrics.EMPTY, // will be filled in when aggregating at pipeline level

                DataSize.ofBytes(physicalWrittenDataSize.get()),

                new Duration(blockedWallNanos.get(), NANOSECONDS).convertToMostSuccinctTimeUnit(),

                finishTiming.getCalls(),
                new Duration(finishWallNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(finishCpuNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),

                DataSize.ofBytes(operatorMemoryContext.getUserMemory()),
                DataSize.ofBytes(getReservedRevocableBytes()),

                DataSize.ofBytes(peakUserMemoryReservation.get()),
                DataSize.ofBytes(peakRevocableMemoryReservation.get()),

                DataSize.ofBytes(spillContext.getSpilledBytes()),

                Optional.ofNullable(getBlockedReason()),
                info);
    }

    static Metrics mergeWithStandardMetrics(
            Metrics customMetrics,
            TDigestHistogram inputRowsDistribution,
            TDigestHistogram cpuTimeDistribution,
            TDigestHistogram scheduledTimeDistribution,
            ResourceUsageTimeSeriesSnapshot resourceUsageTimeSeries)
    {
        Metrics standardMetrics = new Metrics(ImmutableMap.of(
                INPUT_ROWS_DISTRIBUTION_METRIC, inputRowsDistribution,
                CPU_TIME_DISTRIBUTION_METRIC, cpuTimeDistribution,
                SCHEDULED_TIME_DISTRIBUTION_METRIC, scheduledTimeDistribution,
                RESOURCE_USAGE_TIME_SERIES_METRIC, resourceUsageTimeSeries));
        if (customMetrics.getMetrics().isEmpty()) {
            return standardMetrics;
        }
        return customMetrics.mergeWith(standardMetrics);
    }

    private static SettableFuture<Void> createCompletedMemoryFuture()
    {
        SettableFuture<Void> future = SettableFuture.create();
        future.set(null);
        return future;
    }

    private static long nanosBetween(long start, long end)
    {
        return max(0, end - start);
    }

    private class BlockedMonitor
            implements Runnable
    {
        private final long start = System.nanoTime();
        private boolean finished;

        @Override
        public synchronized void run()
        {
            if (finished) {
                return;
            }
            finished = true;
            blockedMonitor.compareAndSet(this, null);
            blockedWallNanos.getAndAdd(getBlockedTime());
        }

        public long getBlockedTime()
        {
            return nanosBetween(start, System.nanoTime());
        }
    }

    @ThreadSafe
    private static class OperatorSpillContext
            implements SpillContext
    {
        private final DriverContext driverContext;
        private final AtomicLong spilledBytes = new AtomicLong();

        public OperatorSpillContext(DriverContext driverContext)
        {
            this.driverContext = driverContext;
        }

        @Override
        public void updateBytes(long bytes)
        {
            if (bytes >= 0) {
                driverContext.reserveSpill(bytes);
                spilledBytes.addAndGet(bytes);
            }
            else {
                driverContext.freeSpill(-bytes);
            }
        }

        public long getSpilledBytes()
        {
            return spilledBytes.longValue();
        }

        @Override
        public void close()
        {
            // Only products of SpillContext.newLocalSpillContext() should be closed.
            throw new UnsupportedOperationException(format("%s should not be closed directly", getClass()));
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("spilledBytes", spilledBytes.get())
                    .toString();
        }
    }

    private static class InternalLocalMemoryContext
            implements LocalMemoryContext
    {
        private final LocalMemoryContext delegate;
        private final AtomicReference<SettableFuture<Void>> memoryFuture;
        private final Runnable allocationListener;
        private final boolean closeable;

        InternalLocalMemoryContext(LocalMemoryContext delegate, AtomicReference<SettableFuture<Void>> memoryFuture, Runnable allocationListener, boolean closeable)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.memoryFuture = requireNonNull(memoryFuture, "memoryFuture is null");
            this.allocationListener = requireNonNull(allocationListener, "allocationListener is null");
            this.closeable = closeable;
        }

        @Override
        public long getBytes()
        {
            return delegate.getBytes();
        }

        @Override
        public ListenableFuture<Void> setBytes(long bytes)
        {
            if (bytes == delegate.getBytes()) {
                return NOT_BLOCKED;
            }

            ListenableFuture<Void> blocked = delegate.setBytes(bytes);
            updateMemoryFuture(blocked, memoryFuture);
            allocationListener.run();
            return blocked;
        }

        @Override
        public ListenableFuture<Void> addBytes(long delta)
        {
            if (delta == 0) {
                return NOT_BLOCKED;
            }
            ListenableFuture<Void> blocked = delegate.addBytes(delta);
            updateMemoryFuture(blocked, memoryFuture);
            allocationListener.run();
            return blocked;
        }

        @Override
        public boolean trySetBytes(long bytes)
        {
            if (delegate.trySetBytes(bytes)) {
                allocationListener.run();
                return true;
            }

            return false;
        }

        @Override
        public void close()
        {
            if (!closeable) {
                throw new UnsupportedOperationException("Called close on unclosable local memory context");
            }
            delegate.close();
            allocationListener.run();
        }
    }

    private static class InternalAggregatedMemoryContext
            implements AggregatedMemoryContext
    {
        private final AggregatedMemoryContext delegate;
        private final AtomicReference<SettableFuture<Void>> memoryFuture;
        private final Runnable allocationListener;
        private final boolean closeable;

        InternalAggregatedMemoryContext(AggregatedMemoryContext delegate, AtomicReference<SettableFuture<Void>> memoryFuture, Runnable allocationListener, boolean closeable)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.memoryFuture = requireNonNull(memoryFuture, "memoryFuture is null");
            this.allocationListener = requireNonNull(allocationListener, "allocationListener is null");
            this.closeable = closeable;
        }

        @Override
        public AggregatedMemoryContext newAggregatedMemoryContext()
        {
            return new InternalAggregatedMemoryContext(delegate.newAggregatedMemoryContext(), memoryFuture, allocationListener, true);
        }

        @Override
        public LocalMemoryContext newLocalMemoryContext(String allocationTag)
        {
            return new InternalLocalMemoryContext(delegate.newLocalMemoryContext(allocationTag), memoryFuture, allocationListener, true);
        }

        @Override
        public long getBytes()
        {
            return delegate.getBytes();
        }

        @Override
        public void close()
        {
            if (!closeable) {
                throw new UnsupportedOperationException("Called close on unclosable aggregated memory context");
            }
            delegate.close();
        }
    }

    @VisibleForTesting
    public MemoryTrackingContext getOperatorMemoryContext()
    {
        return operatorMemoryContext;
    }
}
