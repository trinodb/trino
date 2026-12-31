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
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.stats.Distribution;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.execution.TaskId;
import io.trino.memory.QueryContextVisitor;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.MemoryTrackingContext;
import io.trino.operator.ResourceUsageTimeSeriesRecorder.ResourceUsageTimeSeriesSnapshot;
import io.trino.operator.TaskContext.TaskStatsAccumulator;
import io.trino.spi.metrics.Metrics;

import java.time.Instant;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.operator.OperatorContext.CPU_TIME_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.INPUT_ROWS_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.SCHEDULED_TIME_DISTRIBUTION_METRIC;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.stream.Collectors.toList;

@ThreadSafe
public class PipelineContext
{
    private static final Set<String> STANDARD_DISTRIBUTION_METRICS = ImmutableSet.of(INPUT_ROWS_DISTRIBUTION_METRIC, CPU_TIME_DISTRIBUTION_METRIC, SCHEDULED_TIME_DISTRIBUTION_METRIC);

    private final TaskContext taskContext;
    private final Executor notificationExecutor;
    private final DriverYieldScanner yieldScanner;
    private final ScheduledExecutorService timeoutExecutor;
    private final int pipelineId;

    private final boolean inputPipeline;
    private final boolean outputPipeline;
    private final boolean partitioned;

    private final AtomicLong nextDriverId = new AtomicLong();
    private final ConcurrentNavigableMap<Long, DriverContext> drivers = new ConcurrentSkipListMap<>();

    private final AtomicInteger totalSplits = new AtomicInteger();
    private final AtomicLong totalSplitsWeight = new AtomicLong();
    private final AtomicInteger startedDrivers = new AtomicInteger();
    private final AtomicInteger completedDrivers = new AtomicInteger();
    private final AtomicLong completedSplitsWeight = new AtomicLong();

    private final AtomicReference<Instant> executionStartTime = new AtomicReference<>();
    private final AtomicReference<Instant> lastExecutionStartTime = new AtomicReference<>();
    private final AtomicReference<Instant> lastExecutionEndTime = new AtomicReference<>();

    private final AtomicLong spilledDataSize = new AtomicLong();

    private final Distribution queuedTime = new Distribution();
    private final Distribution elapsedTime = new Distribution();

    private final AtomicLong totalScheduledTime = new AtomicLong();
    private final AtomicLong totalCpuTime = new AtomicLong();
    private final AtomicLong totalBlockedTime = new AtomicLong();

    private final AtomicLong physicalInputDataSize = new AtomicLong();
    private final AtomicLong physicalInputPositions = new AtomicLong();
    private final AtomicLong physicalInputReadTime = new AtomicLong();

    private final AtomicLong internalNetworkInputDataSize = new AtomicLong();
    private final AtomicLong internalNetworkInputPositions = new AtomicLong();

    private final AtomicLong processedInputDataSize = new AtomicLong();
    private final AtomicLong processedInputPositions = new AtomicLong();

    private final AtomicLong inputBlockedTime = new AtomicLong();

    private final AtomicLong outputDataSize = new AtomicLong();
    private final AtomicLong outputPositions = new AtomicLong();

    private final AtomicLong outputBlockedTime = new AtomicLong();

    private final AtomicLong physicalWrittenDataSize = new AtomicLong();

    private final AtomicLong inlinedPositions = new AtomicLong();
    private final AtomicLong inlinedSize = new AtomicLong();

    private final ConcurrentMap<Integer, OperatorStatsSummary> operatorSummaries = new ConcurrentHashMap<>();
    // metrics of the state shared by all instances of an operator in the pipeline
    private final ConcurrentMap<Integer, Supplier<Metrics>> pipelineOperatorMetricsSuppliers = new ConcurrentHashMap<>();
    // info of the state shared by all instances of an operator in the pipeline, reported once rather than per driver
    private final ConcurrentMap<Integer, Supplier<? extends OperatorInfo>> pipelineOperatorInfoSuppliers = new ConcurrentHashMap<>();
    // once the task is done the suppliers are replaced with their final values, so they no longer keep the state they read reachable
    private volatile boolean pipelineOperatorSuppliersFrozen;

    private final MemoryTrackingContext pipelineMemoryContext;

    public PipelineContext(int pipelineId, TaskContext taskContext, Executor notificationExecutor, DriverYieldScanner yieldScanner, ScheduledExecutorService timeoutExecutor, MemoryTrackingContext pipelineMemoryContext, boolean inputPipeline, boolean outputPipeline, boolean partitioned)
    {
        this.pipelineId = pipelineId;
        this.inputPipeline = inputPipeline;
        this.outputPipeline = outputPipeline;
        this.partitioned = partitioned;
        this.taskContext = requireNonNull(taskContext, "taskContext is null");
        this.notificationExecutor = requireNonNull(notificationExecutor, "notificationExecutor is null");
        this.yieldScanner = requireNonNull(yieldScanner, "yieldScanner is null");
        this.timeoutExecutor = requireNonNull(timeoutExecutor, "timeoutExecutor is null");
        this.pipelineMemoryContext = requireNonNull(pipelineMemoryContext, "pipelineMemoryContext is null");
    }

    public TaskContext getTaskContext()
    {
        return taskContext;
    }

    public TaskId getTaskId()
    {
        return taskContext.getTaskId();
    }

    public int getPipelineId()
    {
        return pipelineId;
    }

    public boolean isInputPipeline()
    {
        return inputPipeline;
    }

    public boolean isOutputPipeline()
    {
        return outputPipeline;
    }

    public DriverContext addDriverContext()
    {
        return addDriverContext(0);
    }

    public DriverContext addDriverContext(long splitWeight)
    {
        checkArgument(partitioned || splitWeight == 0, "Only partitioned splits should have weights");
        long driverId = nextDriverId.getAndIncrement();
        DriverContext driverContext = new DriverContext(
                this,
                notificationExecutor,
                yieldScanner,
                timeoutExecutor,
                pipelineMemoryContext.newMemoryTrackingContext(),
                splitWeight,
                driverId);
        drivers.put(driverId, driverContext);
        return driverContext;
    }

    public long getUserMemory()
    {
        if (taskContext.getV2TaskMemory() != null) {
            long bytes = 0;
            for (DriverContext driver : drivers.values()) {
                bytes += driver.getMemoryUsage();
            }
            return bytes;
        }
        return pipelineMemoryContext.getUserMemory();
    }

    public Session getSession()
    {
        return taskContext.getSession();
    }

    public void splitsAdded(int count, long weightSum)
    {
        checkArgument(count >= 0 && weightSum >= 0);
        totalSplits.addAndGet(count);
        if (partitioned && weightSum != 0) {
            totalSplitsWeight.addAndGet(weightSum);
        }
    }

    public void setPipelineOperatorMetricsSupplier(int operatorId, Supplier<Metrics> metricsSupplier)
    {
        pipelineOperatorMetricsSuppliers.putIfAbsent(operatorId, metricsSupplier);
    }

    public void setPipelineOperatorInfoSupplier(int operatorId, Supplier<? extends OperatorInfo> infoSupplier)
    {
        pipelineOperatorInfoSuppliers.putIfAbsent(operatorId, infoSupplier);
    }

    /**
     * Replaces the pipeline-level suppliers with their current values. Called when the task is done, so the
     * stats reported after that keep the final values without keeping the state they read reachable. If a
     * supplier fails, the suppliers are not marked frozen, so the next call tries again.
     */
    public void freezePipelineOperatorSuppliers()
    {
        if (pipelineOperatorSuppliersFrozen) {
            return;
        }
        pipelineOperatorMetricsSuppliers.replaceAll((_, supplier) -> Suppliers.ofInstance(supplier.get()));
        pipelineOperatorInfoSuppliers.replaceAll((_, supplier) -> Suppliers.ofInstance(supplier.get()));
        pipelineOperatorSuppliersFrozen = true;
    }

    public void driverFinished(DriverContext driverContext)
    {
        requireNonNull(driverContext, "driverContext is null");

        if (!drivers.remove(driverContext.getDriverId(), driverContext)) {
            throw new IllegalArgumentException("Unknown driver " + driverContext);
        }

        // always update last execution end time
        lastExecutionEndTime.set(Instant.now());

        completedDrivers.getAndIncrement();
        if (partitioned) {
            addIfNonZero(completedSplitsWeight, driverContext.getSplitWeight());
        }

        queuedTime.add(driverContext.getQueuedTimeNanos());
        elapsedTime.add(driverContext.getElapsedTimeNanos());

        addIfNonZero(totalScheduledTime, driverContext.getTotalScheduledTimeNanos());
        addIfNonZero(totalCpuTime, driverContext.getTotalCpuTimeNanos());
        addIfNonZero(totalBlockedTime, driverContext.getTotalBlockedTimeNanos());

        if (driverContext.getV2Accounting() != null) {
            // a V2 driver records its operator stats in its V2 accounting rather than in operator contexts
            // TODO: add the V2OperatorStats counters to OperatorStatsSummary directly, as OperatorContext.addStatsTo does,
            //  instead of building a DriverStats and filtering out its histograms
            addV2DriverStats(driverContext.getDriverStats());
            return;
        }

        List<OperatorContext> operators = driverContext.getOperatorContextsView();
        if (!operators.isEmpty()) {
            int lastIndex = operators.size() - 1;
            OperatorContext inputOperator = operators.getFirst();
            long inputBlockedWallNanos = inputOperator.getBlockedWallNanos();
            addIfNonZero(physicalInputDataSize, inputOperator.getPhysicalInputDataSize());
            addIfNonZero(physicalInputPositions, inputOperator.getPhysicalInputPositions());
            addIfNonZero(physicalInputReadTime, inputOperator.getPhysicalInputReadTimeNanos());

            addIfNonZero(internalNetworkInputDataSize, inputOperator.getInternalNetworkInputDataSize());
            addIfNonZero(internalNetworkInputPositions, inputOperator.getInternalNetworkPositions());

            addIfNonZero(processedInputDataSize, inputOperator.getInputDataSize());
            addIfNonZero(processedInputPositions, inputOperator.getInputPositions());
            addIfNonZero(inputBlockedTime, inputBlockedWallNanos);

            OperatorContext outputOperator = operators.getLast();
            long outputBlockedWallNanos = lastIndex == 0 ? inputBlockedWallNanos : outputOperator.getBlockedWallNanos();
            addIfNonZero(outputDataSize, outputOperator.getOutputDataSize());
            addIfNonZero(outputPositions, outputOperator.getOutputPositions());
            addIfNonZero(outputBlockedTime, outputBlockedWallNanos);

            int stageId = taskContext.getTaskId().stageId().id();
            long spilledBytes = 0;
            long writtenBytes = 0;
            for (int i = 0; i < operators.size(); i++) {
                OperatorContext operator = operators.get(i);
                spilledBytes += operator.getSpilledBytes();
                writtenBytes += operator.getPhysicalWrittenDataSize();
                long blockedWallNanos;
                if (i == 0) {
                    blockedWallNanos = inputBlockedWallNanos;
                }
                else if (i == lastIndex) {
                    blockedWallNanos = outputBlockedWallNanos;
                }
                else {
                    blockedWallNanos = operator.getBlockedWallNanos();
                }
                int operatorId = operator.getOperatorId();
                OperatorStatsSummary summary = operatorSummaries.get(operatorId);
                if (summary == null) {
                    summary = operatorSummaries.computeIfAbsent(operatorId, _ -> operator.createStatsSummary(stageId, pipelineId));
                }
                operator.addStatsTo(summary, blockedWallNanos);
            }
            addIfNonZero(spilledDataSize, spilledBytes);
            addIfNonZero(physicalWrittenDataSize, writtenBytes);
        }
    }

    private void addV2DriverStats(DriverStats driverStats)
    {
        addIfNonZero(physicalInputDataSize, driverStats.getPhysicalInputDataSize().toBytes());
        addIfNonZero(physicalInputPositions, driverStats.getPhysicalInputPositions());
        addIfNonZero(physicalInputReadTime, driverStats.getPhysicalInputReadTime().roundTo(NANOSECONDS));

        addIfNonZero(internalNetworkInputDataSize, driverStats.getInternalNetworkInputDataSize().toBytes());
        addIfNonZero(internalNetworkInputPositions, driverStats.getInternalNetworkInputPositions());

        addIfNonZero(processedInputDataSize, driverStats.getProcessedInputDataSize().toBytes());
        addIfNonZero(processedInputPositions, driverStats.getProcessedInputPositions());
        addIfNonZero(inputBlockedTime, driverStats.getInputBlockedTime().roundTo(NANOSECONDS));

        addIfNonZero(outputDataSize, driverStats.getOutputDataSize().toBytes());
        addIfNonZero(outputPositions, driverStats.getOutputPositions());
        addIfNonZero(outputBlockedTime, driverStats.getOutputBlockedTime().roundTo(NANOSECONDS));

        addIfNonZero(spilledDataSize, driverStats.getSpilledDataSize().toBytes());
        addIfNonZero(physicalWrittenDataSize, driverStats.getPhysicalWrittenDataSize().toBytes());

        int stageId = taskContext.getTaskId().stageId().id();
        for (OperatorStats operator : driverStats.getOperatorStats()) {
            OperatorStatsSummary summary = operatorSummaries.computeIfAbsent(
                    operator.getOperatorId(),
                    operatorId -> new OperatorStatsSummary(stageId, pipelineId, operatorId, operator.getPlanNodeId(), operator.getSourceId(), operator.getOperatorType()));
            // the summary derives the standard distributions itself, so drop the per-driver copies
            Metrics operatorMetrics = new Metrics(operator.getMetrics().getMetrics().entrySet().stream()
                    .filter(entry -> !STANDARD_DISTRIBUTION_METRICS.contains(entry.getKey()))
                    .collect(toImmutableMap(Entry::getKey, Entry::getValue)));
            summary.add(
                    operator.getOperatorType(),
                    operator.getAddInputCalls(),
                    operator.getAddInputWall().roundTo(NANOSECONDS),
                    operator.getAddInputCpu().roundTo(NANOSECONDS),
                    operator.getPhysicalInputDataSize().toBytes(),
                    operator.getPhysicalInputPositions(),
                    operator.getPhysicalInputReadTime().roundTo(NANOSECONDS),
                    operator.getInternalNetworkInputDataSize().toBytes(),
                    operator.getInternalNetworkInputPositions(),
                    operator.getInputDataSize().toBytes(),
                    operator.getInputPositions(),
                    operator.getGetOutputCalls(),
                    operator.getGetOutputWall().roundTo(NANOSECONDS),
                    operator.getGetOutputCpu().roundTo(NANOSECONDS),
                    operator.getOutputDataSize().toBytes(),
                    operator.getOutputPositions(),
                    operator.getDynamicFilterSplitsProcessed(),
                    operatorMetrics,
                    operator.getConnectorMetrics(),
                    ResourceUsageTimeSeriesSnapshot.EMPTY,
                    operator.getPhysicalWrittenDataSize().toBytes(),
                    operator.getBlockedWall().roundTo(NANOSECONDS),
                    operator.getFinishCalls(),
                    operator.getFinishWall().roundTo(NANOSECONDS),
                    operator.getFinishCpu().roundTo(NANOSECONDS),
                    operator.getUserMemoryReservation().toBytes(),
                    operator.getRevocableMemoryReservation().toBytes(),
                    operator.getPeakUserMemoryReservation().toBytes(),
                    operator.getPeakRevocableMemoryReservation().toBytes(),
                    operator.getSpilledDataSize().toBytes(),
                    operator.getBlockedReason(),
                    operator.getInfo());
        }
    }

    private static void addIfNonZero(AtomicLong counter, long value)
    {
        if (value != 0) {
            counter.getAndAdd(value);
        }
    }

    public void start()
    {
        Instant now = Instant.now();
        executionStartTime.compareAndSet(null, now);
        // always update last execution start time
        lastExecutionStartTime.set(now);

        taskContext.start();

        // Report when no split of this pipeline is left queued, so the coordinator can send more splits
        // without waiting for its next status poll.
        if (partitioned && startedDrivers.incrementAndGet() == totalSplits.get()) {
            taskContext.partitionedSplitQueueDrained();
        }
    }

    public void driverFailed(Throwable cause)
    {
        taskContext.failed(cause);
    }

    public boolean isTerminatingOrDone()
    {
        return taskContext.isTerminatingOrDone();
    }

    public synchronized ListenableFuture<Void> reserveSpill(long bytes)
    {
        return taskContext.reserveSpill(bytes);
    }

    public synchronized void freeSpill(long bytes)
    {
        checkArgument(bytes >= 0, "bytes is negative");
        taskContext.freeSpill(bytes);
    }

    public AggregatedMemoryContext aggregateUserMemoryContext()
    {
        return pipelineMemoryContext.aggregateUserMemoryContext();
    }

    public boolean isPerOperatorCpuTimerEnabled()
    {
        return taskContext.isPerOperatorCpuTimerEnabled();
    }

    public boolean isCpuTimerEnabled()
    {
        return taskContext.isCpuTimerEnabled();
    }

    public AtomicLong getInlinedPositions()
    {
        return inlinedPositions;
    }

    public AtomicLong getInlinedSize()
    {
        return inlinedSize;
    }

    public long getProcessedInputDataSize()
    {
        long total = processedInputDataSize.get();
        for (DriverContext driver : drivers.values()) {
            total += driver.getInputDataSize();
        }
        return total;
    }

    public long getInputPositions()
    {
        long total = processedInputPositions.get();
        for (DriverContext driver : drivers.values()) {
            total += driver.getInputPositions();
        }
        return total;
    }

    public long getOutputDataSize()
    {
        long total = outputDataSize.get();
        for (DriverContext driver : drivers.values()) {
            total += driver.getOutputDataSize();
        }
        return total;
    }

    public long getOutputPositions()
    {
        long total = outputPositions.get();
        for (DriverContext driver : drivers.values()) {
            total += driver.getOutputPositions();
        }
        return total;
    }

    public long getWriterInputDataSize()
    {
        // Avoid using stream api due to performance reasons
        long writerInputDataSize = 0;
        for (DriverContext context : drivers.values()) {
            writerInputDataSize += context.getWriterInputDataSize();
        }
        return writerInputDataSize;
    }

    public long getPhysicalWrittenDataSize()
    {
        // Avoid using stream api due to performance reasons
        long physicalWrittenBytes = 0;
        for (DriverContext context : drivers.values()) {
            physicalWrittenBytes += context.getPhysicalWrittenDataSize();
        }
        return physicalWrittenBytes;
    }

    public PipelineStatus getPipelineStatus()
    {
        return getPipelineStatus(drivers.values().iterator(), totalSplits.get(), completedDrivers.get(), getActivePartitionedSplitsWeight(), partitioned);
    }

    private long getActivePartitionedSplitsWeight()
    {
        if (partitioned) {
            return totalSplitsWeight.get() - completedSplitsWeight.get();
        }
        return 0;
    }

    private void updateTimestampsIfDone()
    {
        // check for end state to avoid callback ordering problems
        if (taskContext.getState().isDone()) {
            Instant now = Instant.now();
            executionStartTime.compareAndSet(null, now);
            lastExecutionStartTime.compareAndSet(null, now);
            lastExecutionEndTime.compareAndSet(null, now);
        }
    }

    void accumulateSummarizedStats(TaskStatsAccumulator accumulator)
    {
        updateTimestampsIfDone();

        Instant lastEndTime = this.lastExecutionEndTime.get();
        if (lastEndTime != null) {
            accumulator.lastExecutionEndTime = max(lastEndTime.toEpochMilli(), accumulator.lastExecutionEndTime);
        }

        int completedDrivers = this.completedDrivers.get();
        List<DriverContext> driverContexts = ImmutableList.copyOf(this.drivers.values());
        int totalSplits = this.totalSplits.get();
        PipelineStatusBuilder pipelineStatusBuilder = new PipelineStatusBuilder(totalSplits, completedDrivers, getActivePartitionedSplitsWeight(), partitioned);

        accumulator.spilledDataSize += this.spilledDataSize.get();

        accumulator.totalScheduledTime += this.totalScheduledTime.get();
        accumulator.totalCpuTime += this.totalCpuTime.get();
        accumulator.totalBlockedTime += this.totalBlockedTime.get();

        if (inputPipeline) {
            accumulator.physicalInputDataSize += this.physicalInputDataSize.get();
            accumulator.physicalInputPositions += this.physicalInputPositions.get();
            accumulator.physicalInputReadTime += this.physicalInputReadTime.get();

            accumulator.internalNetworkInputDataSize += this.internalNetworkInputDataSize.get();
            accumulator.internalNetworkInputPositions += this.internalNetworkInputPositions.get();

            accumulator.processedInputDataSize += this.processedInputDataSize.get();
            accumulator.processedInputPositions += this.processedInputPositions.get();

            accumulator.inputBlockedTime += this.inputBlockedTime.get();
        }

        if (outputPipeline) {
            accumulator.outputDataSize += this.outputDataSize.get();
            accumulator.outputPositions += this.outputPositions.get();

            accumulator.outputBlockedTime += this.outputBlockedTime.get();
        }

        accumulator.physicalWrittenDataSize += this.physicalWrittenDataSize.get();

        boolean hasUnfinishedDrivers = false;
        boolean unfinishedDriversFullyBlocked = true;
        for (DriverContext driverContext : driverContexts) {
            switch (driverContext.accumulateSummarizedStats(accumulator, inputPipeline, outputPipeline)) {
                case QUEUED -> pipelineStatusBuilder.accumulateQueued();
                case RUNNING -> {
                    pipelineStatusBuilder.accumulateRunning(driverContext.getSplitWeight());
                    hasUnfinishedDrivers = true;
                    unfinishedDriversFullyBlocked = false;
                }
                case BLOCKED -> {
                    pipelineStatusBuilder.accumulateBlocked(driverContext.getSplitWeight());
                    hasUnfinishedDrivers = true;
                }
                case FINISHED_RUNNING -> pipelineStatusBuilder.accumulateRunning(driverContext.getSplitWeight());
                case FINISHED_BLOCKED -> pipelineStatusBuilder.accumulateBlocked(driverContext.getSplitWeight());
            }
        }

        PipelineStatus pipelineStatus = pipelineStatusBuilder.build();
        boolean pipelineFullyBlocked = hasUnfinishedDrivers && unfinishedDriversFullyBlocked;

        if (pipelineStatus.runningDrivers() > 0 || pipelineStatus.runningPartitionedDrivers() > 0 || pipelineStatus.blockedDrivers() > 0) {
            // pipeline is running
            accumulator.hasRunningPipelines = true;
            accumulator.runningPipelinesFullyBlocked &= pipelineFullyBlocked;
        }

        accumulator.totalDrivers += completedDrivers + driverContexts.size();
        accumulator.queuedDrivers += pipelineStatus.queuedDrivers();
        accumulator.queuedPartitionedDrivers += pipelineStatus.queuedPartitionedDrivers();
        accumulator.queuedPartitionedSplitsWeight += pipelineStatus.queuedPartitionedSplitsWeight();
        accumulator.runningDrivers += pipelineStatus.runningDrivers();
        accumulator.runningPartitionedDrivers += pipelineStatus.runningPartitionedDrivers();
        accumulator.runningPartitionedSplitsWeight += pipelineStatus.runningPartitionedSplitsWeight();
        accumulator.blockedDrivers += pipelineStatus.blockedDrivers();
        accumulator.completedDrivers += completedDrivers;
    }

    public PipelineStats getPipelineStats()
    {
        updateTimestampsIfDone();

        int completedDrivers = this.completedDrivers.get();
        List<DriverContext> driverContexts = ImmutableList.copyOf(this.drivers.values());
        int totalSplits = this.totalSplits.get();
        PipelineStatusBuilder pipelineStatusBuilder = new PipelineStatusBuilder(totalSplits, completedDrivers, getActivePartitionedSplitsWeight(), partitioned);

        int totalDrivers = completedDrivers + driverContexts.size();

        long spilledDataSize = this.spilledDataSize.get();

        Distribution queuedTime = this.queuedTime.duplicate();
        Distribution elapsedTime = this.elapsedTime.duplicate();

        long totalScheduledTime = this.totalScheduledTime.get();
        long totalCpuTime = this.totalCpuTime.get();
        long totalBlockedTime = this.totalBlockedTime.get();

        long physicalInputDataSize = this.physicalInputDataSize.get();
        long physicalInputPositions = this.physicalInputPositions.get();

        long internalNetworkInputDataSize = this.internalNetworkInputDataSize.get();
        long internalNetworkInputPositions = this.internalNetworkInputPositions.get();

        long processedInputDataSize = this.processedInputDataSize.get();
        long processedInputPositions = this.processedInputPositions.get();
        long physicalInputReadTime = this.physicalInputReadTime.get();

        long inputBlockedTime = this.inputBlockedTime.get();

        long outputDataSize = this.outputDataSize.get();
        long outputPositions = this.outputPositions.get();

        long outputBlockedTime = this.outputBlockedTime.get();

        long physicalWrittenDataSize = this.physicalWrittenDataSize.get();

        ImmutableSet.Builder<BlockedReason> blockedReasons = ImmutableSet.builder();
        boolean hasUnfinishedDrivers = false;
        boolean unfinishedDriversFullyBlocked = true;

        Map<Integer, Metrics> pipelineOperatorMetrics = new HashMap<>();
        for (Entry<Integer, Supplier<Metrics>> entry : pipelineOperatorMetricsSuppliers.entrySet()) {
            pipelineOperatorMetrics.put(entry.getKey(), entry.getValue().get());
        }
        TreeMap<Integer, OperatorStats> operatorSummaries = new TreeMap<>();
        for (Entry<Integer, OperatorStatsSummary> entry : this.operatorSummaries.entrySet()) {
            int operatorId = entry.getKey();
            Metrics pipelineLevelMetrics = pipelineOperatorMetrics.getOrDefault(operatorId, Metrics.EMPTY);
            OperatorStats summary = entry.getValue().build(pipelineLevelMetrics);
            if (summary != null) {
                operatorSummaries.put(operatorId, summary);
            }
        }
        // Expect the same number of operators as existing summaries, with one operator per driver context in the resulting multimap
        ListMultimap<Integer, OperatorStats> runningOperators = ArrayListMultimap.create(operatorSummaries.size(), driverContexts.size());
        ImmutableList.Builder<DriverStats> drivers = ImmutableList.builderWithExpectedSize(driverContexts.size());
        for (DriverContext driverContext : driverContexts) {
            DriverStats driverStats = driverContext.getDriverStats();
            drivers.add(driverStats);
            pipelineStatusBuilder.accumulate(driverStats, driverContext.getSplitWeight());
            if (driverStats.getStartTime() != null && driverStats.getEndTime() == null) {
                // driver has started running, but not yet completed
                hasUnfinishedDrivers = true;
                unfinishedDriversFullyBlocked &= driverStats.isFullyBlocked();
                blockedReasons.addAll(driverStats.getBlockedReasons());
            }

            spilledDataSize += driverStats.getSpilledDataSize().toBytes();

            queuedTime.add(driverStats.getQueuedTime().roundTo(NANOSECONDS));
            elapsedTime.add(driverStats.getElapsedTime().roundTo(NANOSECONDS));

            totalScheduledTime += driverStats.getTotalScheduledTime().roundTo(NANOSECONDS);
            totalCpuTime += driverStats.getTotalCpuTime().roundTo(NANOSECONDS);
            totalBlockedTime += driverStats.getTotalBlockedTime().roundTo(NANOSECONDS);

            for (OperatorStats operatorStats : driverStats.getOperatorStats()) {
                runningOperators.put(operatorStats.getOperatorId(), operatorStats);
            }

            physicalInputDataSize += driverStats.getPhysicalInputDataSize().toBytes();
            physicalInputPositions += driverStats.getPhysicalInputPositions();
            physicalInputReadTime += driverStats.getPhysicalInputReadTime().roundTo(NANOSECONDS);

            internalNetworkInputDataSize += driverStats.getInternalNetworkInputDataSize().toBytes();
            internalNetworkInputPositions += driverStats.getInternalNetworkInputPositions();

            processedInputDataSize += driverStats.getProcessedInputDataSize().toBytes();
            processedInputPositions += driverStats.getProcessedInputPositions();

            inputBlockedTime += driverStats.getInputBlockedTime().roundTo(NANOSECONDS);

            outputDataSize += driverStats.getOutputDataSize().toBytes();
            outputPositions += driverStats.getOutputPositions();

            outputBlockedTime += driverStats.getOutputBlockedTime().roundTo(NANOSECONDS);

            physicalWrittenDataSize += driverStats.getPhysicalWrittenDataSize().toBytes();
        }

        // Computes the combined stats from existing completed operators and those still running
        BiFunction<Integer, OperatorStats, OperatorStats> combineOperatorStats = (operatorId, current) -> {
            List<OperatorStats> runningStats = runningOperators.get(operatorId);
            if (runningStats.isEmpty()) {
                return current;
            }
            Metrics pipelineLevelMetrics = pipelineOperatorMetrics.getOrDefault(operatorId, Metrics.EMPTY);
            if (current != null) {
                return current.addFillingPipelineMetrics(runningStats, pipelineLevelMetrics);
            }
            else {
                OperatorStats combined = runningStats.get(0);
                if (runningStats.size() > 1) {
                    combined = combined.addFillingPipelineMetrics(runningStats.subList(1, runningStats.size()), pipelineLevelMetrics);
                }
                else if (pipelineLevelMetrics != Metrics.EMPTY) {
                    combined = combined.withPipelineMetrics(pipelineLevelMetrics);
                }
                return combined;
            }
        };
        for (Integer operatorId : runningOperators.keySet()) {
            operatorSummaries.compute(operatorId, combineOperatorStats);
        }
        for (Entry<Integer, Supplier<? extends OperatorInfo>> entry : pipelineOperatorInfoSuppliers.entrySet()) {
            operatorSummaries.computeIfPresent(entry.getKey(), (_, summary) -> summary.withInfo(entry.getValue().get()));
        }

        PipelineStatus pipelineStatus = pipelineStatusBuilder.build();
        boolean fullyBlocked = hasUnfinishedDrivers && unfinishedDriversFullyBlocked;

        return new PipelineStats(
                pipelineId,

                executionStartTime.get(),
                lastExecutionStartTime.get(),
                lastExecutionEndTime.get(),

                inputPipeline,
                outputPipeline,

                totalDrivers,
                pipelineStatus.queuedDrivers(),
                pipelineStatus.queuedPartitionedDrivers(),
                pipelineStatus.queuedPartitionedSplitsWeight(),
                pipelineStatus.runningDrivers(),
                pipelineStatus.runningPartitionedDrivers(),
                pipelineStatus.runningPartitionedSplitsWeight(),
                pipelineStatus.blockedDrivers(),
                completedDrivers,

                succinctBytes(getUserMemory()),
                succinctBytes(pipelineMemoryContext.getRevocableMemory()),

                succinctBytes(spilledDataSize),

                queuedTime.snapshot(),
                elapsedTime.snapshot(),

                new Duration(totalScheduledTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(totalCpuTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(totalBlockedTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                fullyBlocked,
                blockedReasons.build(),

                succinctBytes(physicalInputDataSize),
                physicalInputPositions,
                new Duration(physicalInputReadTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),

                succinctBytes(internalNetworkInputDataSize),
                internalNetworkInputPositions,

                succinctBytes(processedInputDataSize),
                processedInputPositions,

                new Duration(inputBlockedTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),

                succinctBytes(outputDataSize),
                outputPositions,

                new Duration(outputBlockedTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),

                succinctBytes(physicalWrittenDataSize),

                ImmutableList.copyOf(operatorSummaries.values()),
                drivers.build());
    }

    public <C, R> R accept(QueryContextVisitor<C, R> visitor, C context)
    {
        return visitor.visitPipelineContext(this, context);
    }

    public <C, R> List<R> acceptChildren(QueryContextVisitor<C, R> visitor, C context)
    {
        return drivers.values().stream()
                .map(driver -> driver.accept(visitor, context))
                .collect(toList());
    }

    @VisibleForTesting
    public MemoryTrackingContext getPipelineMemoryContext()
    {
        return pipelineMemoryContext;
    }

    private static PipelineStatus getPipelineStatus(Iterator<DriverContext> driverContextsIterator, int totalSplits, int completedDrivers, long activePartitionedSplitsWeight, boolean partitioned)
    {
        PipelineStatusBuilder builder = new PipelineStatusBuilder(totalSplits, completedDrivers, activePartitionedSplitsWeight, partitioned);
        while (driverContextsIterator.hasNext()) {
            builder.accumulate(driverContextsIterator.next());
        }
        return builder.build();
    }

    /**
     * Allows building a {@link PipelineStatus} from a series of {@link DriverContext} instances,
     * {@link DriverStats} instances, or summarized per-driver states. In {@link PipelineContext#getPipelineStats()}
     * where {@link DriverStats} instances are already created as a state snapshot of {@link DriverContext}, using
     * those instead of re-checking the fields on {@link DriverContext} is cheaper since it avoids extra volatile reads
     * and reduces the opportunities to read inconsistent values.
     */
    private static final class PipelineStatusBuilder
    {
        private final int totalSplits;
        private final int completedDrivers;
        private final long activePartitionedSplitsWeight;
        private final boolean partitioned;
        private int runningDrivers;
        private int blockedDrivers;
        private long runningSplitsWeight;
        private long blockedSplitsWeight;
        // When a split for a partitioned pipeline is delivered to a worker,
        // conceptually, the worker would have an additional driver.
        // The queuedDrivers field in PipelineStatus is supposed to represent this.
        // However, due to implementation details of SqlTaskExecution, it may defer instantiation of drivers.
        //
        // physically queued drivers: actual number of instantiated drivers whose execution hasn't started
        // conceptually queued drivers: includes assigned splits that haven't been turned into a driver
        private int physicallyQueuedDrivers;

        private PipelineStatusBuilder(int totalSplits, int completedDrivers, long activePartitionedSplitsWeight, boolean partitioned)
        {
            this.totalSplits = totalSplits;
            this.completedDrivers = completedDrivers;
            this.activePartitionedSplitsWeight = activePartitionedSplitsWeight;
            this.partitioned = partitioned;
        }

        public void accumulateQueued()
        {
            physicallyQueuedDrivers++;
        }

        public void accumulateBlocked(long splitWeight)
        {
            blockedDrivers++;
            blockedSplitsWeight += splitWeight;
        }

        public void accumulateRunning(long splitWeight)
        {
            runningDrivers++;
            runningSplitsWeight += splitWeight;
        }

        public void accumulate(DriverContext driverContext)
        {
            if (!driverContext.isExecutionStarted()) {
                accumulateQueued();
            }
            else if (driverContext.isFullyBlocked()) {
                accumulateBlocked(driverContext.getSplitWeight());
            }
            else {
                accumulateRunning(driverContext.getSplitWeight());
            }
        }

        public void accumulate(DriverStats driverStats, long splitWeight)
        {
            if (driverStats.getStartTime() == null) {
                // driver has not started running
                accumulateQueued();
            }
            else if (driverStats.isFullyBlocked()) {
                accumulateBlocked(splitWeight);
            }
            else {
                accumulateRunning(splitWeight);
            }
        }

        public PipelineStatus build()
        {
            int queuedDrivers;
            int queuedPartitionedSplits;
            int runningPartitionedSplits;
            long queuedPartitionedSplitsWeight;
            long runningPartitionedSplitsWeight;
            if (partitioned) {
                queuedDrivers = totalSplits - runningDrivers - blockedDrivers - completedDrivers;
                if (queuedDrivers < 0) {
                    // It is possible to observe negative here because inputs to the above expression was not taken in a snapshot.
                    queuedDrivers = 0;
                }
                queuedPartitionedSplitsWeight = activePartitionedSplitsWeight - runningSplitsWeight - blockedSplitsWeight;
                if (queuedDrivers == 0 || queuedPartitionedSplitsWeight < 0) {
                    // negative or inconsistent count vs weight inputs might occur
                    queuedPartitionedSplitsWeight = 0;
                }
                queuedPartitionedSplits = queuedDrivers;
                runningPartitionedSplits = runningDrivers;
                runningPartitionedSplitsWeight = runningSplitsWeight;
            }
            else {
                queuedDrivers = physicallyQueuedDrivers;
                queuedPartitionedSplits = 0;
                queuedPartitionedSplitsWeight = 0;
                runningPartitionedSplits = 0;
                runningPartitionedSplitsWeight = 0;
            }
            return new PipelineStatus(queuedDrivers, runningDrivers, blockedDrivers, queuedPartitionedSplits, queuedPartitionedSplitsWeight, runningPartitionedSplits, runningPartitionedSplitsWeight);
        }
    }
}
