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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.execution.TaskId;
import io.trino.execution.v2.V2DriverAccounting;
import io.trino.memory.QueryContextVisitor;
import io.trino.memory.context.MemoryTrackingContext;
import io.trino.operator.OperationTimer.OperationTiming;
import io.trino.operator.TaskContext.TaskStatsAccumulator;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.Iterables.getFirst;
import static com.google.common.collect.Iterables.getLast;
import static io.airlift.units.DataSize.succinctBytes;
import static io.airlift.units.Duration.succinctDuration;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.stream.Collectors.toList;

/**
 * Only calling getDriverStats is ThreadSafe
 */
public class DriverContext
{
    private final PipelineContext pipelineContext;
    private final Executor notificationExecutor;
    private final ScheduledExecutorService timeoutExecutor;

    private final AtomicBoolean finished = new AtomicBoolean();

    private final Instant createdTime = Instant.now();
    private final long createNanos = System.nanoTime();

    private final AtomicLong startNanos = new AtomicLong();
    private final AtomicLong endNanos = new AtomicLong();

    private final OperationTiming overallTiming = new OperationTiming();

    private final AtomicReference<BlockedMonitor> blockedMonitor = new AtomicReference<>();
    private final AtomicLong blockedWallNanos = new AtomicLong();

    private final AtomicReference<Instant> executionStartTime = new AtomicReference<>();
    private final AtomicReference<Instant> executionEndTime = new AtomicReference<>();
    private final AtomicReference<Optional<Duration>> blockedTimeout = new AtomicReference<>(Optional.empty());

    private final MemoryTrackingContext driverMemoryContext;
    @Nullable
    private volatile V2DriverAccounting v2Accounting;

    private final DriverYieldSignal yieldSignal;

    private final List<OperatorContext> operatorContexts = new CopyOnWriteArrayList<>();
    private final long splitWeight;
    private final long driverId;

    DriverContext(
            PipelineContext pipelineContext,
            Executor notificationExecutor,
            DriverYieldScanner yieldScanner,
            ScheduledExecutorService timeoutExecutor,
            MemoryTrackingContext driverMemoryContext,
            long splitWeight,
            long driverId)
    {
        this.pipelineContext = requireNonNull(pipelineContext, "pipelineContext is null");
        this.notificationExecutor = requireNonNull(notificationExecutor, "notificationExecutor is null");
        this.timeoutExecutor = requireNonNull(timeoutExecutor, "timeoutExecutor is null");
        this.driverMemoryContext = requireNonNull(driverMemoryContext, "driverMemoryContext is null");
        this.yieldSignal = new DriverYieldSignal(yieldScanner);
        this.splitWeight = splitWeight;
        this.driverId = driverId;
        checkArgument(splitWeight >= 0, "splitWeight must be >= 0, found: %s", splitWeight);
    }

    long getDriverId()
    {
        return driverId;
    }

    public TaskId getTaskId()
    {
        return pipelineContext.getTaskId();
    }

    public long getSplitWeight()
    {
        return splitWeight;
    }

    public OperatorContext addOperatorContext(int operatorId, PlanNodeId planNodeId, String operatorType)
    {
        return addOperatorContext(operatorId, planNodeId, Optional.empty(), operatorType);
    }

    public OperatorContext addOperatorContext(int operatorId, PlanNodeId planNodeId, Optional<PlanNodeId> sourceId, String operatorType)
    {
        checkArgument(operatorId >= 0, "operatorId is negative");

        for (OperatorContext operatorContext : operatorContexts) {
            checkArgument(operatorId != operatorContext.getOperatorId(), "A context already exists for operatorId %s", operatorId);
        }

        OperatorContext operatorContext = new OperatorContext(
                operatorId,
                planNodeId,
                sourceId,
                operatorType,
                this,
                notificationExecutor,
                driverMemoryContext.newMemoryTrackingContext());
        operatorContexts.add(operatorContext);
        return operatorContext;
    }

    public List<OperatorContext> getOperatorContexts()
    {
        return ImmutableList.copyOf(operatorContexts);
    }

    public PipelineContext getPipelineContext()
    {
        return pipelineContext;
    }

    public Session getSession()
    {
        return pipelineContext.getSession();
    }

    public void startProcessTimer()
    {
        // Must update startNanos first so that the value is valid once executionStartTime is not null
        if (executionStartTime.get() == null && startNanos.compareAndSet(0, System.nanoTime())) {
            executionStartTime.set(Instant.now());
            pipelineContext.start();
        }
    }

    public void recordProcessed(OperationTimer operationTimer)
    {
        operationTimer.end(overallTiming);
    }

    public void recordBlocked(ListenableFuture<Void> blocked)
    {
        requireNonNull(blocked, "blocked is null");

        BlockedMonitor monitor = new BlockedMonitor();

        BlockedMonitor oldMonitor = blockedMonitor.getAndSet(monitor);
        if (oldMonitor != null) {
            oldMonitor.run();
        }

        blocked.addListener(monitor, notificationExecutor);
    }

    public void finished()
    {
        if (!finished.compareAndSet(false, true)) {
            // already finished
            return;
        }
        // Must update endNanos first, so that the value is valid after executionEndTime is not null
        endNanos.set(System.nanoTime());
        executionEndTime.set(Instant.now());

        pipelineContext.driverFinished(this);
    }

    public void failed(Throwable cause)
    {
        if (finished.compareAndSet(false, true)) {
            pipelineContext.driverFailed(cause);
        }
    }

    public boolean isTerminatingOrDone()
    {
        return finished.get() || pipelineContext.isTerminatingOrDone();
    }

    public ListenableFuture<Void> reserveSpill(long bytes)
    {
        return pipelineContext.reserveSpill(bytes);
    }

    public void freeSpill(long bytes)
    {
        if (bytes == 0) {
            return;
        }
        checkArgument(bytes > 0, "bytes is negative");
        pipelineContext.freeSpill(bytes);
    }

    public DriverYieldSignal getYieldSignal()
    {
        return yieldSignal;
    }

    public long getMemoryUsage()
    {
        V2DriverAccounting accounting = v2Accounting;
        return (accounting != null ? accounting.getMemoryUsage() : 0) + driverMemoryContext.getUserMemory();
    }

    @Nullable
    public V2DriverAccounting getV2Accounting()
    {
        return v2Accounting;
    }

    public void setV2Accounting(@Nullable V2DriverAccounting v2Accounting)
    {
        this.v2Accounting = v2Accounting;
    }

    public long getRevocableMemoryUsage()
    {
        return driverMemoryContext.getRevocableMemory();
    }

    public boolean isPerOperatorCpuTimerEnabled()
    {
        return pipelineContext.isPerOperatorCpuTimerEnabled();
    }

    public boolean isCpuTimerEnabled()
    {
        return pipelineContext.isCpuTimerEnabled();
    }

    public long getInputDataSize()
    {
        V2DriverAccounting accounting = v2Accounting;
        if (accounting != null) {
            return accounting.getInputDataSize();
        }
        OperatorContext inputOperator = getFirst(operatorContexts, null);
        if (inputOperator != null) {
            return inputOperator.getInputDataSize();
        }
        return 0;
    }

    public long getInputPositions()
    {
        V2DriverAccounting accounting = v2Accounting;
        if (accounting != null) {
            return accounting.getInputPositions();
        }
        OperatorContext inputOperator = getFirst(operatorContexts, null);
        if (inputOperator != null) {
            return inputOperator.getInputPositions();
        }
        return 0;
    }

    public long getOutputDataSize()
    {
        V2DriverAccounting accounting = v2Accounting;
        if (accounting != null) {
            return accounting.getOutputDataSize();
        }
        OperatorContext inputOperator = getLast(operatorContexts, null);
        if (inputOperator != null) {
            return inputOperator.getOutputDataSize();
        }
        return 0;
    }

    public long getOutputPositions()
    {
        V2DriverAccounting accounting = v2Accounting;
        if (accounting != null) {
            return accounting.getOutputPositions();
        }
        OperatorContext inputOperator = getLast(operatorContexts, null);
        if (inputOperator != null) {
            return inputOperator.getOutputPositions();
        }
        return 0;
    }

    public long getWriterInputDataSize()
    {
        V2DriverAccounting accounting = v2Accounting;
        if (accounting != null) {
            return accounting.getWriterInputDataSize();
        }
        // Avoid using stream api for performance reasons
        long writerInputDataSize = 0;
        for (OperatorContext context : operatorContexts) {
            writerInputDataSize += context.getWriterInputDataSize();
        }
        return writerInputDataSize;
    }

    public long getPhysicalWrittenDataSize()
    {
        V2DriverAccounting accounting = v2Accounting;
        if (accounting != null) {
            return accounting.getPhysicalWrittenDataSize();
        }
        // Avoid using stream api for performance reasons
        long physicalWrittenBytes = 0;
        for (OperatorContext context : operatorContexts) {
            physicalWrittenBytes += context.getPhysicalWrittenDataSize();
        }
        return physicalWrittenBytes;
    }

    public boolean isExecutionStarted()
    {
        return executionStartTime.get() != null;
    }

    public boolean isFullyBlocked()
    {
        return blockedMonitor.get() != null;
    }

    public List<OperatorStats> getOperatorStats()
    {
        V2DriverAccounting accounting = v2Accounting;
        if (accounting != null) {
            return accounting.getOperatorStats();
        }
        ImmutableList.Builder<OperatorStats> builder = ImmutableList.builderWithExpectedSize(operatorContexts.size());
        for (OperatorContext operatorContext : operatorContexts) {
            builder.add(operatorContext.getOperatorStats());
        }
        return builder.build();
    }

    List<OperatorContext> getOperatorContextsView()
    {
        return Collections.unmodifiableList(operatorContexts);
    }

    long getTotalScheduledTimeNanos()
    {
        return overallTiming.getWallNanos();
    }

    long getTotalCpuTimeNanos()
    {
        return overallTiming.getCpuNanos();
    }

    long getTotalBlockedTimeNanos()
    {
        return getTotalBlockedTimeNanos(blockedMonitor.get());
    }

    private long getTotalBlockedTimeNanos(@Nullable BlockedMonitor blockedMonitor)
    {
        long totalBlockedTime = blockedWallNanos.get();
        if (blockedMonitor != null) {
            totalBlockedTime += blockedMonitor.getBlockedTime();
        }
        return totalBlockedTime;
    }

    long getQueuedTimeNanos()
    {
        return getQueuedTimeNanos(executionStartTime.get());
    }

    private long getQueuedTimeNanos(@Nullable Instant executionStartTime)
    {
        // startNanos is always valid once executionStartTime is not null
        return nanosBetween(createNanos, executionStartTime == null ? System.nanoTime() : startNanos.get());
    }

    long getElapsedTimeNanos()
    {
        return getElapsedTimeNanos(executionEndTime.get());
    }

    private long getElapsedTimeNanos(@Nullable Instant executionEndTime)
    {
        // endNanos is always valid once executionEndTime is not null
        return nanosBetween(createNanos, executionEndTime == null ? System.nanoTime() : endNanos.get());
    }

    // A driver that has finished but has not yet been removed from the pipeline still counts as
    // running or blocked in driver counts, but is excluded from fully-blocked and blocked reasons.
    enum SummarizedDriverState
    {
        QUEUED,
        RUNNING,
        BLOCKED,
        FINISHED_RUNNING,
        FINISHED_BLOCKED,
    }

    SummarizedDriverState accumulateSummarizedStats(TaskStatsAccumulator accumulator, boolean inputPipeline, boolean outputPipeline)
    {
        accumulator.totalScheduledTime += getTotalScheduledTimeNanos();
        accumulator.totalCpuTime += getTotalCpuTimeNanos();

        BlockedMonitor blockedMonitor = this.blockedMonitor.get();
        accumulator.totalBlockedTime += getTotalBlockedTimeNanos(blockedMonitor);

        Instant executionStartTime = this.executionStartTime.get();
        Instant executionEndTime = this.executionEndTime.get();
        boolean started = executionStartTime != null;
        boolean unfinished = started && executionEndTime == null;
        boolean fullyBlocked = blockedMonitor != null;

        OperatorContext firstOperator = null;
        OperatorContext lastOperator = null;
        long spilledDataSize = 0;
        long writerInputDataSize = 0;
        long physicalWrittenDataSize = 0;
        for (OperatorContext operator : operatorContexts) {
            if (firstOperator == null) {
                firstOperator = operator;
            }
            lastOperator = operator;

            spilledDataSize += operator.getSpilledBytes();
            writerInputDataSize += operator.getWriterInputDataSize();
            physicalWrittenDataSize += operator.getPhysicalWrittenDataSize();
            if (unfinished) {
                BlockedReason blockedReason = operator.getBlockedReason();
                if (blockedReason != null) {
                    accumulator.addBlockedReason(blockedReason);
                }
            }
        }

        accumulator.spilledDataSize += spilledDataSize;
        accumulator.writerInputDataSize += writerInputDataSize;
        accumulator.physicalWrittenDataSize += physicalWrittenDataSize;

        if (v2Accounting != null) {
            // a V2 driver records its operator stats in its V2 accounting rather than in operator contexts
            accumulateV2SummarizedStats(accumulator, inputPipeline, outputPipeline, unfinished);
        }

        if (firstOperator != null) {
            long inputBlockedWallNanos = 0;
            if (inputPipeline) {
                inputBlockedWallNanos = firstOperator.getBlockedWallNanos();
                accumulator.physicalInputDataSize += firstOperator.getPhysicalInputDataSize();
                accumulator.physicalInputPositions += firstOperator.getPhysicalInputPositions();
                accumulator.physicalInputReadTime += firstOperator.getPhysicalInputReadTimeNanos();

                accumulator.internalNetworkInputDataSize += firstOperator.getInternalNetworkInputDataSize();
                accumulator.internalNetworkInputPositions += firstOperator.getInternalNetworkPositions();

                accumulator.processedInputDataSize += firstOperator.getInputDataSize();
                accumulator.processedInputPositions += firstOperator.getInputPositions();
                accumulator.inputBlockedTime += inputBlockedWallNanos;
            }

            if (outputPipeline) {
                long outputBlockedWallNanos = inputPipeline && firstOperator == lastOperator ? inputBlockedWallNanos : lastOperator.getBlockedWallNanos();
                accumulator.outputDataSize += lastOperator.getOutputDataSize();
                accumulator.outputPositions += lastOperator.getOutputPositions();
                accumulator.outputBlockedTime += outputBlockedWallNanos;
            }
        }

        if (!started) {
            return SummarizedDriverState.QUEUED;
        }
        if (unfinished) {
            return fullyBlocked ? SummarizedDriverState.BLOCKED : SummarizedDriverState.RUNNING;
        }
        return fullyBlocked ? SummarizedDriverState.FINISHED_BLOCKED : SummarizedDriverState.FINISHED_RUNNING;
    }

    // TODO: add the V2OperatorStats counters to the accumulator directly, instead of building a DriverStats
    private void accumulateV2SummarizedStats(TaskStatsAccumulator accumulator, boolean inputPipeline, boolean outputPipeline, boolean unfinished)
    {
        DriverStats driverStats = getDriverStats();
        accumulator.spilledDataSize += driverStats.getSpilledDataSize().toBytes();
        accumulator.writerInputDataSize += getWriterInputDataSize();
        accumulator.physicalWrittenDataSize += driverStats.getPhysicalWrittenDataSize().toBytes();
        if (unfinished) {
            accumulator.addBlockedReasons(driverStats.getBlockedReasons());
        }

        if (inputPipeline) {
            accumulator.physicalInputDataSize += driverStats.getPhysicalInputDataSize().toBytes();
            accumulator.physicalInputPositions += driverStats.getPhysicalInputPositions();
            accumulator.physicalInputReadTime += driverStats.getPhysicalInputReadTime().roundTo(NANOSECONDS);

            accumulator.internalNetworkInputDataSize += driverStats.getInternalNetworkInputDataSize().toBytes();
            accumulator.internalNetworkInputPositions += driverStats.getInternalNetworkInputPositions();

            accumulator.processedInputDataSize += driverStats.getProcessedInputDataSize().toBytes();
            accumulator.processedInputPositions += driverStats.getProcessedInputPositions();
            accumulator.inputBlockedTime += driverStats.getInputBlockedTime().roundTo(NANOSECONDS);
        }

        if (outputPipeline) {
            accumulator.outputDataSize += driverStats.getOutputDataSize().toBytes();
            accumulator.outputPositions += driverStats.getOutputPositions();
            accumulator.outputBlockedTime += driverStats.getOutputBlockedTime().roundTo(NANOSECONDS);
        }
    }

    public DriverStats getDriverStats()
    {
        long totalScheduledTime = getTotalScheduledTimeNanos();
        long totalCpuTime = getTotalCpuTimeNanos();

        BlockedMonitor blockedMonitor = this.blockedMonitor.get();
        long totalBlockedTime = getTotalBlockedTimeNanos(blockedMonitor);

        Instant executionStartTime = this.executionStartTime.get();
        Duration queuedTime = new Duration(getQueuedTimeNanos(executionStartTime), NANOSECONDS);

        Instant executionEndTime = this.executionEndTime.get();
        Duration elapsedTime = new Duration(getElapsedTimeNanos(executionEndTime), NANOSECONDS);

        List<OperatorStats> operators = getOperatorStats();
        OperatorStats inputOperator = getFirst(operators, null);

        DataSize physicalInputDataSize;
        long physicalInputPositions;
        Duration physicalInputReadTime;

        DataSize internalNetworkInputDataSize;
        long internalNetworkInputPositions;

        Duration rawInputReadTime;

        DataSize processedInputDataSize;
        long processedInputPositions;
        Duration inputBlockedTime;
        DataSize outputDataSize;
        long outputPositions;
        Duration outputBlockedTime;
        if (inputOperator != null) {
            physicalInputDataSize = inputOperator.getPhysicalInputDataSize();
            physicalInputPositions = inputOperator.getPhysicalInputPositions();
            physicalInputReadTime = inputOperator.getPhysicalInputReadTime();

            internalNetworkInputDataSize = inputOperator.getInternalNetworkInputDataSize();
            internalNetworkInputPositions = inputOperator.getInternalNetworkInputPositions();

            rawInputReadTime = inputOperator.getAddInputWall();

            processedInputDataSize = inputOperator.getInputDataSize();
            processedInputPositions = inputOperator.getInputPositions();

            inputBlockedTime = inputOperator.getBlockedWall();

            OperatorStats outputOperator = requireNonNull(getLast(operators, null));
            outputDataSize = outputOperator.getOutputDataSize();
            outputPositions = outputOperator.getOutputPositions();

            outputBlockedTime = outputOperator.getBlockedWall();
        }
        else {
            physicalInputDataSize = DataSize.ofBytes(0);
            physicalInputPositions = 0;
            physicalInputReadTime = succinctDuration(0, MILLISECONDS);

            internalNetworkInputDataSize = DataSize.ofBytes(0);
            internalNetworkInputPositions = 0;

            rawInputReadTime = succinctDuration(0, MILLISECONDS);

            processedInputDataSize = DataSize.ofBytes(0);
            processedInputPositions = 0;

            inputBlockedTime = succinctDuration(0, MILLISECONDS);

            outputDataSize = DataSize.ofBytes(0);
            outputPositions = 0;

            outputBlockedTime = succinctDuration(0, MILLISECONDS);
        }

        ImmutableSet.Builder<BlockedReason> builder = ImmutableSet.builder();
        long spilledDataSize = 0;
        long physicalWrittenDataSize = 0;
        for (OperatorStats operator : operators) {
            spilledDataSize += operator.getSpilledDataSize().toBytes();
            physicalWrittenDataSize += operator.getPhysicalWrittenDataSize().toBytes();
            if (operator.getBlockedReason().isPresent()) {
                builder.add(operator.getBlockedReason().get());
            }
        }

        return new DriverStats(
                createdTime,
                executionStartTime,
                executionEndTime,
                queuedTime.convertToMostSuccinctTimeUnit(),
                elapsedTime.convertToMostSuccinctTimeUnit(),
                succinctBytes(getMemoryUsage()),
                succinctBytes(driverMemoryContext.getRevocableMemory()),
                succinctBytes(spilledDataSize),
                new Duration(totalScheduledTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(totalCpuTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(totalBlockedTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                blockedMonitor != null,
                builder.build(),
                physicalInputDataSize.succinct(),
                physicalInputPositions,
                physicalInputReadTime,
                internalNetworkInputDataSize.succinct(),
                internalNetworkInputPositions,
                rawInputReadTime,
                processedInputDataSize.succinct(),
                processedInputPositions,
                inputBlockedTime,
                outputDataSize.succinct(),
                outputPositions,
                outputBlockedTime,
                succinctBytes(physicalWrittenDataSize),
                operators);
    }

    public <C, R> R accept(QueryContextVisitor<C, R> visitor, C context)
    {
        return visitor.visitDriverContext(this, context);
    }

    public <C, R> List<R> acceptChildren(QueryContextVisitor<C, R> visitor, C context)
    {
        return operatorContexts.stream()
                .map(operatorContext -> operatorContext.accept(visitor, context))
                .collect(toList());
    }

    public ScheduledExecutorService getTimeoutExecutor()
    {
        return timeoutExecutor;
    }

    public void setBlockedTimeout(Duration duration)
    {
        this.blockedTimeout.set(Optional.of(duration));
    }

    public Optional<Duration> getBlockedTimeout()
    {
        return blockedTimeout.get();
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
        public void run()
        {
            synchronized (this) {
                if (finished) {
                    return;
                }
                finished = true;
                blockedMonitor.compareAndSet(this, null);
                blockedWallNanos.getAndAdd(getBlockedTime());
            }
        }

        public long getBlockedTime()
        {
            return nanosBetween(start, System.nanoTime());
        }
    }
}
