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
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.stats.Distribution;
import io.airlift.stats.TDigest;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.execution.TaskId;
import io.trino.memory.QueryContextVisitor;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.MemoryTrackingContext;
import io.trino.operator.OperationTimer.OperationTiming;
import io.trino.operator.ResourceUsageTimeSeriesRecorder.ResourceUsageTimeSeriesSnapshot;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Mergeable;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.airlift.units.DataSize.succinctBytes;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.stream.Collectors.toList;

@ThreadSafe
public class PipelineContext
{
    private final TaskContext taskContext;
    private final Executor notificationExecutor;
    private final ScheduledExecutorService yieldExecutor;
    private final ScheduledExecutorService timeoutExecutor;
    private final int pipelineId;

    private final boolean inputPipeline;
    private final boolean outputPipeline;
    private final boolean partitioned;

    private final Set<DriverContext> drivers = ConcurrentHashMap.newKeySet();

    private final AtomicInteger totalSplits = new AtomicInteger();
    private final AtomicLong totalSplitsWeight = new AtomicLong();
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
    // pre-merged metrics which are shared among instances of given operator within pipeline
    private final ConcurrentMap<Integer, Metrics> pipelineOperatorMetrics = new ConcurrentHashMap<>();

    private final MemoryTrackingContext pipelineMemoryContext;

    public PipelineContext(int pipelineId, TaskContext taskContext, Executor notificationExecutor, ScheduledExecutorService yieldExecutor, ScheduledExecutorService timeoutExecutor, MemoryTrackingContext pipelineMemoryContext, boolean inputPipeline, boolean outputPipeline, boolean partitioned)
    {
        this.pipelineId = pipelineId;
        this.inputPipeline = inputPipeline;
        this.outputPipeline = outputPipeline;
        this.partitioned = partitioned;
        this.taskContext = requireNonNull(taskContext, "taskContext is null");
        this.notificationExecutor = requireNonNull(notificationExecutor, "notificationExecutor is null");
        this.yieldExecutor = requireNonNull(yieldExecutor, "yieldExecutor is null");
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
        DriverContext driverContext = new DriverContext(
                this,
                notificationExecutor,
                yieldExecutor,
                timeoutExecutor,
                pipelineMemoryContext.newMemoryTrackingContext(),
                splitWeight);
        drivers.add(driverContext);
        return driverContext;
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

    public void setPipelineOperatorMetrics(int operatorId, Metrics metrics)
    {
        pipelineOperatorMetrics.put(operatorId, metrics);
    }

    public void driverFinished(DriverContext driverContext)
    {
        requireNonNull(driverContext, "driverContext is null");

        if (!drivers.remove(driverContext)) {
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

        List<OperatorContext> operators = driverContext.getOperatorContextsRaw();
        if (!operators.isEmpty()) {
            OperatorContext inputOperator = operators.getFirst();
            addIfNonZero(physicalInputDataSize, inputOperator.getPhysicalInputDataSize());
            addIfNonZero(physicalInputPositions, inputOperator.getPhysicalInputPositions());
            addIfNonZero(physicalInputReadTime, inputOperator.getPhysicalInputReadTimeNanos());

            addIfNonZero(internalNetworkInputDataSize, inputOperator.getInternalNetworkInputDataSize());
            addIfNonZero(internalNetworkInputPositions, inputOperator.getInternalNetworkPositions());

            addIfNonZero(processedInputDataSize, inputOperator.getInputDataSize());
            addIfNonZero(processedInputPositions, inputOperator.getInputPositions());
            addIfNonZero(inputBlockedTime, inputOperator.getBlockedWallNanos());

            OperatorContext outputOperator = operators.getLast();
            addIfNonZero(outputDataSize, outputOperator.getOutputDataSize());
            addIfNonZero(outputPositions, outputOperator.getOutputPositions());
            addIfNonZero(outputBlockedTime, outputOperator.getBlockedWallNanos());

            int stageId = taskContext.getTaskId().stageId().id();
            long spilledBytes = 0;
            long writtenBytes = 0;
            for (OperatorContext operator : operators) {
                spilledBytes += operator.getSpilledBytes();
                writtenBytes += operator.getPhysicalWrittenDataSize();
                operatorSummaries.computeIfAbsent(
                                operator.getOperatorId(),
                                _ -> new OperatorStatsSummary(
                                        stageId,
                                        pipelineId,
                                        operator.getOperatorId(),
                                        operator.getPlanNodeId(),
                                        operator.getSourceId(),
                                        operator.getOperatorType()))
                        .add(operator);
            }
            addIfNonZero(spilledDataSize, spilledBytes);
            addIfNonZero(physicalWrittenDataSize, writtenBytes);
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
        for (DriverContext driver : drivers) {
            total += driver.getInputDataSize();
        }
        return total;
    }

    public long getInputPositions()
    {
        long total = processedInputPositions.get();
        for (DriverContext driver : drivers) {
            total += driver.getInputPositions();
        }
        return total;
    }

    public long getOutputDataSize()
    {
        long total = outputDataSize.get();
        for (DriverContext driver : drivers) {
            total += driver.getOutputDataSize();
        }
        return total;
    }

    public long getOutputPositions()
    {
        long total = outputPositions.get();
        for (DriverContext driver : drivers) {
            total += driver.getOutputPositions();
        }
        return total;
    }

    public long getWriterInputDataSize()
    {
        // Avoid using stream api due to performance reasons
        long writerInputDataSize = 0;
        for (DriverContext context : drivers) {
            writerInputDataSize += context.getWriterInputDataSize();
        }
        return writerInputDataSize;
    }

    public long getPhysicalWrittenDataSize()
    {
        // Avoid using stream api due to performance reasons
        long physicalWrittenBytes = 0;
        for (DriverContext context : drivers) {
            physicalWrittenBytes += context.getPhysicalWrittenDataSize();
        }
        return physicalWrittenBytes;
    }

    public PipelineStatus getPipelineStatus()
    {
        return getPipelineStatus(drivers.iterator(), totalSplits.get(), completedDrivers.get(), getActivePartitionedSplitsWeight(), partitioned);
    }

    private long getActivePartitionedSplitsWeight()
    {
        if (partitioned) {
            return totalSplitsWeight.get() - completedSplitsWeight.get();
        }
        return 0;
    }

    public PipelineStats getPipelineStats()
    {
        // check for end state to avoid callback ordering problems
        if (taskContext.getState().isDone()) {
            Instant now = Instant.now();
            executionStartTime.compareAndSet(null, now);
            lastExecutionStartTime.compareAndSet(null, now);
            lastExecutionEndTime.compareAndSet(null, now);
        }

        int completedDrivers = this.completedDrivers.get();
        List<DriverContext> driverContexts = ImmutableList.copyOf(this.drivers);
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

        TreeMap<Integer, OperatorStats> operatorSummaries = new TreeMap<>();
        for (Map.Entry<Integer, OperatorStatsSummary> entry : this.operatorSummaries.entrySet()) {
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

                succinctBytes(pipelineMemoryContext.getUserMemory()),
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
        return drivers.stream()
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
     * Allows building a {@link PipelineStatus} either from a series of {@link DriverContext} instances or
     * {@link DriverStats} instances. In {@link PipelineContext#getPipelineStats()} where {@link DriverStats}
     * instances are already created as a state snapshot of {@link DriverContext}, using those instead of
     * re-checking the fields on {@link DriverContext} is cheaper since it avoids extra volatile reads and
     * reduces the opportunities to read inconsistent values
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

        public void accumulate(DriverContext driverContext)
        {
            if (!driverContext.isExecutionStarted()) {
                physicallyQueuedDrivers++;
            }
            else if (driverContext.isFullyBlocked()) {
                blockedDrivers++;
                blockedSplitsWeight += driverContext.getSplitWeight();
            }
            else {
                runningDrivers++;
                runningSplitsWeight += driverContext.getSplitWeight();
            }
        }

        public void accumulate(DriverStats driverStats, long splitWeight)
        {
            if (driverStats.getStartTime() == null) {
                // driver has not started running
                physicallyQueuedDrivers++;
            }
            else if (driverStats.isFullyBlocked()) {
                blockedDrivers++;
                blockedSplitsWeight += splitWeight;
            }
            else {
                runningDrivers++;
                runningSplitsWeight += splitWeight;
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

    private static final class OperatorStatsSummary
    {
        private static final double NANOS_PER_SECOND = 1_000_000_000.0;
        private static final int METRICS_COMPACTION_THRESHOLD = 64;

        private final int stageId;
        private final int pipelineId;
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final Optional<PlanNodeId> sourceId;
        private final String operatorType;

        private long totalDrivers;

        private long addInputCalls;
        private long addInputWallNanos;
        private long addInputCpuNanos;
        private long physicalInputDataSize;
        private long physicalInputPositions;
        private long physicalInputReadTimeNanos;
        private long internalNetworkInputDataSize;
        private long internalNetworkInputPositions;
        private long inputDataSize;
        private long inputPositions;
        private double sumSquaredInputPositions;

        private long getOutputCalls;
        private long getOutputWallNanos;
        private long getOutputCpuNanos;
        private long outputDataSize;
        private long outputPositions;

        private long dynamicFilterSplitsProcessed;

        private final TDigest inputRowsDistribution = new TDigest();
        private final TDigest cpuTimeDistribution = new TDigest();
        private final TDigest scheduledTimeDistribution = new TDigest();
        @Nullable
        private List<ResourceUsageTimeSeriesSnapshot> pendingTimeSeries;
        @Nullable
        private MetricMapAccumulator customMetrics;
        @Nullable
        private MetricMapAccumulator connectorMetrics;

        private long physicalWrittenDataSize;
        private long blockedWallNanos;

        private long finishCalls;
        private long finishWallNanos;
        private long finishCpuNanos;

        private long userMemoryReservation;
        private long revocableMemoryReservation;
        private long peakUserMemoryReservation;
        private long peakRevocableMemoryReservation;

        private long spilledDataSize;

        private Optional<BlockedReason> blockedReason = Optional.empty();

        @Nullable
        private OperatorInfo info;
        @Nullable
        private List<OperatorInfo> pendingInfos;

        private OperatorStatsSummary(
                int stageId,
                int pipelineId,
                int operatorId,
                PlanNodeId planNodeId,
                Optional<PlanNodeId> sourceId,
                String operatorType)
        {
            this.stageId = stageId;
            this.pipelineId = pipelineId;
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.sourceId = requireNonNull(sourceId, "sourceId is null");
            this.operatorType = requireNonNull(operatorType, "operatorType is null");
        }

        public void add(OperatorContext operator)
        {
            checkArgument(operator.getOperatorId() == operatorId, "Expected operatorId to be %s but was %s", operatorId, operator.getOperatorId());
            checkArgument(operator.getOperatorType().equals(operatorType), "Expected operatorType to be %s but was %s", operatorType, operator.getOperatorType());

            OperatorInfo operatorInfo = operator.getOperatorInfo();
            ResourceUsageTimeSeriesSnapshot timeSeriesSnapshot = operator.getCpuTimeSeriesRecorder().snapshot();

            OperationTiming addInputTiming = operator.getAddInputTiming();
            OperationTiming getOutputTiming = operator.getGetOutputTiming();
            OperationTiming finishTiming = operator.getFinishTiming();
            long addInputWall = addInputTiming.getWallNanos();
            long addInputCpu = addInputTiming.getCpuNanos();
            long getOutputWall = getOutputTiming.getWallNanos();
            long getOutputCpu = getOutputTiming.getCpuNanos();
            long finishWall = finishTiming.getWallNanos();
            long finishCpu = finishTiming.getCpuNanos();
            long inputPositionsCount = operator.getInputPositions();

            synchronized (this) {
                this.addInputCalls += addInputTiming.getCalls();
                this.addInputWallNanos += addInputWall;
                this.addInputCpuNanos += addInputCpu;
                this.physicalInputDataSize += operator.getPhysicalInputDataSize();
                this.physicalInputPositions += operator.getPhysicalInputPositions();
                this.physicalInputReadTimeNanos += operator.getPhysicalInputReadTimeNanos();
                this.internalNetworkInputDataSize += operator.getInternalNetworkInputDataSize();
                this.internalNetworkInputPositions += operator.getInternalNetworkPositions();
                this.inputDataSize += operator.getInputDataSize();
                this.inputPositions += inputPositionsCount;
                this.sumSquaredInputPositions += (double) inputPositionsCount * inputPositionsCount;

                this.getOutputCalls += getOutputTiming.getCalls();
                this.getOutputWallNanos += getOutputWall;
                this.getOutputCpuNanos += getOutputCpu;
                this.outputDataSize += operator.getOutputDataSize();
                this.outputPositions += operator.getOutputPositions();

                this.dynamicFilterSplitsProcessed += operator.getDynamicFilterSplitsProcessed();

                this.inputRowsDistribution.add(inputPositionsCount);
                this.cpuTimeDistribution.add((addInputCpu + getOutputCpu + finishCpu) / NANOS_PER_SECOND);
                this.scheduledTimeDistribution.add((addInputWall + getOutputWall + finishWall) / NANOS_PER_SECOND);

                if (!timeSeriesSnapshot.isEmpty()) {
                    if (this.pendingTimeSeries == null) {
                        this.pendingTimeSeries = new ArrayList<>();
                    }
                    this.pendingTimeSeries.add(timeSeriesSnapshot);
                    if (this.pendingTimeSeries.size() >= METRICS_COMPACTION_THRESHOLD) {
                        compactPendingTimeSeries();
                    }
                }

                Metrics operatorMetrics = operator.getLatestMetrics();
                if (!operatorMetrics.getMetrics().isEmpty()) {
                    if (this.customMetrics == null) {
                        this.customMetrics = new MetricMapAccumulator();
                    }
                    this.customMetrics.add(operatorMetrics);
                }
                Metrics operatorConnectorMetrics = operator.getLatestConnectorMetrics();
                if (!operatorConnectorMetrics.getMetrics().isEmpty()) {
                    if (this.connectorMetrics == null) {
                        this.connectorMetrics = new MetricMapAccumulator();
                    }
                    this.connectorMetrics.add(operatorConnectorMetrics);
                }

                this.physicalWrittenDataSize += operator.getPhysicalWrittenDataSize();
                this.blockedWallNanos += operator.getBlockedWallNanos();

                this.finishCalls += finishTiming.getCalls();
                this.finishWallNanos += finishWall;
                this.finishCpuNanos += finishCpu;

                this.userMemoryReservation += operator.getUserMemoryReservation();
                this.revocableMemoryReservation += operator.getReservedRevocableBytes();
                this.peakUserMemoryReservation = max(this.peakUserMemoryReservation, operator.getPeakUserMemoryReservation());
                this.peakRevocableMemoryReservation = max(this.peakRevocableMemoryReservation, operator.getPeakRevocableMemoryReservation());

                this.spilledDataSize += operator.getSpilledBytes();

                Optional<BlockedReason> operatorBlockedReason = operator.getBlockedReason();
                if (operatorBlockedReason.isPresent()) {
                    this.blockedReason = operatorBlockedReason;
                }

                if (this.totalDrivers == 0) {
                    this.info = operatorInfo;
                }
                else if (this.info != null) {
                    if (this.info instanceof Mergeable<?>) {
                        if (operatorInfo != null) {
                            verify(this.info.getClass() == operatorInfo.getClass(), "Cannot merge operator infos: %s and %s", this.info, operatorInfo);
                            if (this.pendingInfos == null) {
                                this.pendingInfos = new ArrayList<>();
                            }
                            this.pendingInfos.add(operatorInfo);
                            if (this.pendingInfos.size() >= METRICS_COMPACTION_THRESHOLD) {
                                compactPendingInfos();
                            }
                        }
                    }
                    else {
                        this.info = null;
                    }
                }

                this.totalDrivers++;
            }
        }

        @Nullable
        public synchronized OperatorStats build(Metrics pipelineLevelMetrics)
        {
            if (totalDrivers == 0) {
                return null;
            }

            compactPendingInfos();
            ResourceUsageTimeSeriesSnapshot timeSeriesSnapshot = compactPendingTimeSeries();

            Metrics builtMetrics = OperatorContext.mergeWithStandardMetrics(
                    customMetrics == null ? Metrics.EMPTY : customMetrics.build(),
                    new TDigestHistogram(TDigest.copyOf(inputRowsDistribution)),
                    new TDigestHistogram(TDigest.copyOf(cpuTimeDistribution)),
                    new TDigestHistogram(TDigest.copyOf(scheduledTimeDistribution)),
                    timeSeriesSnapshot);
            Metrics builtConnectorMetrics = connectorMetrics == null ? Metrics.EMPTY : connectorMetrics.build();

            return new OperatorStats(
                    stageId,
                    pipelineId,
                    operatorId,
                    planNodeId,
                    sourceId,
                    operatorType,

                    totalDrivers,

                    addInputCalls,
                    new Duration(addInputWallNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                    new Duration(addInputCpuNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                    DataSize.ofBytes(physicalInputDataSize),
                    physicalInputPositions,
                    new Duration(physicalInputReadTimeNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                    DataSize.ofBytes(internalNetworkInputDataSize),
                    internalNetworkInputPositions,
                    DataSize.ofBytes(inputDataSize),
                    inputPositions,
                    sumSquaredInputPositions,

                    getOutputCalls,
                    new Duration(getOutputWallNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                    new Duration(getOutputCpuNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                    DataSize.ofBytes(outputDataSize),
                    outputPositions,

                    dynamicFilterSplitsProcessed,
                    builtMetrics,
                    builtConnectorMetrics,
                    pipelineLevelMetrics,

                    DataSize.ofBytes(physicalWrittenDataSize),

                    new Duration(blockedWallNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),

                    finishCalls,
                    new Duration(finishWallNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                    new Duration(finishCpuNanos, NANOSECONDS).convertToMostSuccinctTimeUnit(),

                    DataSize.ofBytes(userMemoryReservation),
                    DataSize.ofBytes(revocableMemoryReservation),
                    DataSize.ofBytes(peakUserMemoryReservation),
                    DataSize.ofBytes(peakRevocableMemoryReservation),

                    DataSize.ofBytes(spilledDataSize),

                    blockedReason,
                    info);
        }

        @SuppressWarnings("unchecked")
        private void compactPendingInfos()
        {
            if (pendingInfos == null || pendingInfos.isEmpty()) {
                return;
            }
            Mergeable<OperatorInfo> base = (Mergeable<OperatorInfo>) info;
            info = (OperatorInfo) base.mergeWith(pendingInfos);
            pendingInfos.clear();
        }

        private ResourceUsageTimeSeriesSnapshot compactPendingTimeSeries()
        {
            if (pendingTimeSeries == null || pendingTimeSeries.isEmpty()) {
                return ResourceUsageTimeSeriesSnapshot.EMPTY;
            }
            if (pendingTimeSeries.size() == 1) {
                return pendingTimeSeries.getFirst();
            }
            ResourceUsageTimeSeriesSnapshot merged = ResourceUsageTimeSeriesRecorder.merge(pendingTimeSeries);
            pendingTimeSeries.clear();
            pendingTimeSeries.add(merged);
            return merged;
        }
    }

    private static final class MetricMapAccumulator
    {
        private static final int COMPACTION_THRESHOLD = 64;

        private final Map<String, List<Metric<?>>> groupedMetrics = new HashMap<>();

        public void add(Metrics metrics)
        {
            for (Map.Entry<String, Metric<?>> entry : metrics.getMetrics().entrySet()) {
                List<Metric<?>> values = groupedMetrics.computeIfAbsent(entry.getKey(), _ -> new ArrayList<>());
                values.add(entry.getValue());
                if (values.size() >= COMPACTION_THRESHOLD) {
                    Metric<?> merged = mergeMetricList(values);
                    values.clear();
                    values.add(merged);
                }
            }
        }

        public Metrics build()
        {
            if (groupedMetrics.isEmpty()) {
                return Metrics.EMPTY;
            }
            Map<String, Metric<?>> merged = new HashMap<>(groupedMetrics.size());
            for (Map.Entry<String, List<Metric<?>>> entry : groupedMetrics.entrySet()) {
                List<Metric<?>> values = entry.getValue();
                if (values.size() == 1) {
                    merged.put(entry.getKey(), values.getFirst());
                }
                else {
                    Metric<?> combined = mergeMetricList(values);
                    values.clear();
                    values.add(combined);
                    merged.put(entry.getKey(), combined);
                }
            }
            return new Metrics(merged);
        }

        @SuppressWarnings({"rawtypes", "unchecked"})
        private static Metric<?> mergeMetricList(List<Metric<?>> values)
        {
            return (Metric<?>) ((Metric) values.getFirst()).mergeWith(values.subList(1, values.size()));
        }
    }
}
