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

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.v2.DriverControl.TimingPhase;
import io.trino.execution.v2.memory.V2OperatorMemory;
import io.trino.operator.DriverContext;
import io.trino.operator.OperatorInfo;
import io.trino.operator.OperatorStats;
import io.trino.operator.SpillContext;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.BlockedReason.WAITING_FOR_MEMORY;
import static io.trino.operator.OperatorContext.CPU_TIME_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.INPUT_ROWS_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.SCHEDULED_TIME_DISTRIBUTION_METRIC;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/// Per-operator V2 statistics owned by a single driver thread and read
/// lock-free by pull-only stats snapshots. Uses plain opaque long fields
/// with zero hot-path allocations or atomic read-modify-writes.
public final class V2OperatorStats
{
    private static final VarHandle ADD_INPUT_CALLS;
    private static final VarHandle ADD_INPUT_WALL_NANOS;
    private static final VarHandle ADD_INPUT_CPU_NANOS;
    private static final VarHandle GET_OUTPUT_CALLS;
    private static final VarHandle GET_OUTPUT_WALL_NANOS;
    private static final VarHandle GET_OUTPUT_CPU_NANOS;
    private static final VarHandle FINISH_CALLS;
    private static final VarHandle FINISH_WALL_NANOS;
    private static final VarHandle FINISH_CPU_NANOS;
    private static final VarHandle BLOCKED_WALL_NANOS;
    private static final VarHandle PHYSICAL_INPUT_DATA_SIZE;
    private static final VarHandle PHYSICAL_INPUT_POSITIONS;
    private static final VarHandle PHYSICAL_INPUT_READ_TIME_NANOS;
    private static final VarHandle INTERNAL_NETWORK_INPUT_DATA_SIZE;
    private static final VarHandle INTERNAL_NETWORK_POSITIONS;
    private static final VarHandle INPUT_DATA_SIZE;
    private static final VarHandle INPUT_POSITIONS;
    private static final VarHandle OUTPUT_DATA_SIZE;
    private static final VarHandle OUTPUT_POSITIONS;
    private static final VarHandle DYNAMIC_FILTER_SPLITS_PROCESSED;
    private static final VarHandle WRITER_INPUT_DATA_SIZE;
    private static final VarHandle PHYSICAL_WRITTEN_DATA_SIZE;
    private static final VarHandle SPILLED_BYTES;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            ADD_INPUT_CALLS = lookup.findVarHandle(V2OperatorStats.class, "addInputCalls", long.class);
            ADD_INPUT_WALL_NANOS = lookup.findVarHandle(V2OperatorStats.class, "addInputWallNanos", long.class);
            ADD_INPUT_CPU_NANOS = lookup.findVarHandle(V2OperatorStats.class, "addInputCpuNanos", long.class);
            GET_OUTPUT_CALLS = lookup.findVarHandle(V2OperatorStats.class, "getOutputCalls", long.class);
            GET_OUTPUT_WALL_NANOS = lookup.findVarHandle(V2OperatorStats.class, "getOutputWallNanos", long.class);
            GET_OUTPUT_CPU_NANOS = lookup.findVarHandle(V2OperatorStats.class, "getOutputCpuNanos", long.class);
            FINISH_CALLS = lookup.findVarHandle(V2OperatorStats.class, "finishCalls", long.class);
            FINISH_WALL_NANOS = lookup.findVarHandle(V2OperatorStats.class, "finishWallNanos", long.class);
            FINISH_CPU_NANOS = lookup.findVarHandle(V2OperatorStats.class, "finishCpuNanos", long.class);
            BLOCKED_WALL_NANOS = lookup.findVarHandle(V2OperatorStats.class, "blockedWallNanos", long.class);
            PHYSICAL_INPUT_DATA_SIZE = lookup.findVarHandle(V2OperatorStats.class, "physicalInputDataSize", long.class);
            PHYSICAL_INPUT_POSITIONS = lookup.findVarHandle(V2OperatorStats.class, "physicalInputPositions", long.class);
            PHYSICAL_INPUT_READ_TIME_NANOS = lookup.findVarHandle(V2OperatorStats.class, "physicalInputReadTimeNanos", long.class);
            INTERNAL_NETWORK_INPUT_DATA_SIZE = lookup.findVarHandle(V2OperatorStats.class, "internalNetworkInputDataSize", long.class);
            INTERNAL_NETWORK_POSITIONS = lookup.findVarHandle(V2OperatorStats.class, "internalNetworkPositions", long.class);
            INPUT_DATA_SIZE = lookup.findVarHandle(V2OperatorStats.class, "inputDataSize", long.class);
            INPUT_POSITIONS = lookup.findVarHandle(V2OperatorStats.class, "inputPositions", long.class);
            OUTPUT_DATA_SIZE = lookup.findVarHandle(V2OperatorStats.class, "outputDataSize", long.class);
            OUTPUT_POSITIONS = lookup.findVarHandle(V2OperatorStats.class, "outputPositions", long.class);
            DYNAMIC_FILTER_SPLITS_PROCESSED = lookup.findVarHandle(V2OperatorStats.class, "dynamicFilterSplitsProcessed", long.class);
            WRITER_INPUT_DATA_SIZE = lookup.findVarHandle(V2OperatorStats.class, "writerInputDataSize", long.class);
            PHYSICAL_WRITTEN_DATA_SIZE = lookup.findVarHandle(V2OperatorStats.class, "physicalWrittenDataSize", long.class);
            SPILLED_BYTES = lookup.findVarHandle(V2OperatorStats.class, "spilledBytes", long.class);
        }
        catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final DriverContext driverContext;
    private final int operatorId;
    private final PlanNodeId planNodeId;
    private final Optional<PlanNodeId> sourceId;
    private final String operatorType;
    private final V2OperatorMemory operatorMemory;
    private final SpillContext spillContext;

    private long addInputCalls;
    private long addInputWallNanos;
    private long addInputCpuNanos;
    private long getOutputCalls;
    private long getOutputWallNanos;
    private long getOutputCpuNanos;
    private long finishCalls;
    private long finishWallNanos;
    private long finishCpuNanos;
    private long blockedWallNanos;
    private long physicalInputDataSize;
    private long physicalInputPositions;
    private long physicalInputReadTimeNanos;
    private long internalNetworkInputDataSize;
    private long internalNetworkPositions;
    private long inputDataSize;
    private long inputPositions;
    private long outputDataSize;
    private long outputPositions;
    private long dynamicFilterSplitsProcessed;
    private long writerInputDataSize;
    private long physicalWrittenDataSize;
    private long spilledBytes;

    private volatile Metrics metrics = Metrics.EMPTY;
    private volatile Metrics connectorMetrics = Metrics.EMPTY;
    @Nullable
    private volatile Supplier<? extends OperatorInfo> infoSupplier;

    V2OperatorStats(
            DriverContext driverContext,
            int operatorId,
            PlanNodeId planNodeId,
            Optional<PlanNodeId> sourceId,
            String operatorType,
            V2OperatorMemory operatorMemory)
    {
        this.driverContext = requireNonNull(driverContext, "driverContext is null");
        this.operatorId = operatorId;
        this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
        this.sourceId = requireNonNull(sourceId, "sourceId is null");
        this.operatorType = requireNonNull(operatorType, "operatorType is null");
        this.operatorMemory = requireNonNull(operatorMemory, "operatorMemory is null");
        this.spillContext = new OperatorSpillContext();
    }

    public int operatorId()
    {
        return operatorId;
    }

    public PlanNodeId planNodeId()
    {
        return planNodeId;
    }

    public String operatorType()
    {
        return operatorType;
    }

    public V2OperatorMemory operatorMemory()
    {
        return operatorMemory;
    }

    public ListenableFuture<Void> memoryBlockedFuture()
    {
        return operatorMemory.blockedFuture();
    }

    public SpillContext newLocalSpillContext()
    {
        return spillContext.newLocalSpillContext();
    }

    public void recordCall(TimingPhase phase)
    {
        requireNonNull(phase, "phase is null");
        switch (phase) {
            case SOURCE -> GET_OUTPUT_CALLS.setOpaque(this, getOutputCalls + 1);
            case PROCESS -> ADD_INPUT_CALLS.setOpaque(this, addInputCalls + 1);
            case FINISH -> FINISH_CALLS.setOpaque(this, finishCalls + 1);
        }
    }

    /// Record one interval of a call. A park, a yield or a nested delivery splits a call into several.
    public void recordTiming(TimingPhase phase, long wallNanos, long cpuNanos)
    {
        requireNonNull(phase, "phase is null");
        checkArgument(wallNanos >= 0, "wallNanos is negative (%s)", wallNanos);
        checkArgument(cpuNanos >= 0, "cpuNanos is negative (%s)", cpuNanos);
        switch (phase) {
            case SOURCE -> {
                GET_OUTPUT_WALL_NANOS.setOpaque(this, getOutputWallNanos + wallNanos);
                GET_OUTPUT_CPU_NANOS.setOpaque(this, getOutputCpuNanos + cpuNanos);
            }
            case PROCESS -> {
                ADD_INPUT_WALL_NANOS.setOpaque(this, addInputWallNanos + wallNanos);
                ADD_INPUT_CPU_NANOS.setOpaque(this, addInputCpuNanos + cpuNanos);
            }
            case FINISH -> {
                FINISH_WALL_NANOS.setOpaque(this, finishWallNanos + wallNanos);
                FINISH_CPU_NANOS.setOpaque(this, finishCpuNanos + cpuNanos);
            }
        }
    }

    public void recordBlocked(long wallNanos)
    {
        checkArgument(wallNanos >= 0, "wallNanos is negative (%s)", wallNanos);
        if (wallNanos != 0) {
            BLOCKED_WALL_NANOS.setOpaque(this, blockedWallNanos + wallNanos);
        }
    }

    public void recordProcessedInput(long sizeInBytes, long positions)
    {
        checkArgument(sizeInBytes >= 0, "sizeInBytes is negative (%s)", sizeInBytes);
        checkArgument(positions >= 0, "positions is negative (%s)", positions);
        if (sizeInBytes != 0) {
            INPUT_DATA_SIZE.setOpaque(this, inputDataSize + sizeInBytes);
        }
        if (positions != 0) {
            INPUT_POSITIONS.setOpaque(this, inputPositions + positions);
        }
    }

    public void recordOutput(long sizeInBytes, long positions)
    {
        checkArgument(sizeInBytes >= 0, "sizeInBytes is negative (%s)", sizeInBytes);
        checkArgument(positions >= 0, "positions is negative (%s)", positions);
        if (sizeInBytes != 0) {
            OUTPUT_DATA_SIZE.setOpaque(this, outputDataSize + sizeInBytes);
        }
        if (positions != 0) {
            OUTPUT_POSITIONS.setOpaque(this, outputPositions + positions);
        }
    }

    public void recordPhysicalInputWithTiming(long sizeInBytes, long positions, long readNanos)
    {
        checkArgument(sizeInBytes >= 0, "sizeInBytes is negative (%s)", sizeInBytes);
        checkArgument(positions >= 0, "positions is negative (%s)", positions);
        checkArgument(readNanos >= 0, "readNanos is negative (%s)", readNanos);
        if (sizeInBytes != 0) {
            PHYSICAL_INPUT_DATA_SIZE.setOpaque(this, physicalInputDataSize + sizeInBytes);
        }
        if (positions != 0) {
            PHYSICAL_INPUT_POSITIONS.setOpaque(this, physicalInputPositions + positions);
        }
        if (readNanos != 0) {
            PHYSICAL_INPUT_READ_TIME_NANOS.setOpaque(this, physicalInputReadTimeNanos + readNanos);
        }
    }

    public void recordNetworkInput(long sizeInBytes, long positions)
    {
        checkArgument(sizeInBytes >= 0, "sizeInBytes is negative (%s)", sizeInBytes);
        checkArgument(positions >= 0, "positions is negative (%s)", positions);
        if (sizeInBytes != 0) {
            INTERNAL_NETWORK_INPUT_DATA_SIZE.setOpaque(this, internalNetworkInputDataSize + sizeInBytes);
        }
        if (positions != 0) {
            INTERNAL_NETWORK_POSITIONS.setOpaque(this, internalNetworkPositions + positions);
        }
    }

    public void recordDynamicFilterSplitProcessed(long dynamicFilterSplits)
    {
        checkArgument(dynamicFilterSplits >= 0, "dynamicFilterSplits is negative (%s)", dynamicFilterSplits);
        if (dynamicFilterSplits != 0) {
            DYNAMIC_FILTER_SPLITS_PROCESSED.setOpaque(this, dynamicFilterSplitsProcessed + dynamicFilterSplits);
        }
    }

    public void recordWriterInputDataSize(long sizeInBytes)
    {
        checkArgument(sizeInBytes >= 0, "sizeInBytes is negative (%s)", sizeInBytes);
        if (sizeInBytes != 0) {
            WRITER_INPUT_DATA_SIZE.setOpaque(this, writerInputDataSize + sizeInBytes);
        }
    }

    public void recordPhysicalWrittenData(long sizeInBytes)
    {
        // Connector sinks include buffered uncompressed estimates in getCompletedBytes()
        // that can shrink when compressed stripes or files flush, so negative deltas are valid.
        if (sizeInBytes != 0) {
            PHYSICAL_WRITTEN_DATA_SIZE.setOpaque(this, physicalWrittenDataSize + sizeInBytes);
        }
    }

    /// Count spill that takes no local spill space. The spill context counts what it reserves.
    public void recordSpilledData(long sizeInBytes)
    {
        checkArgument(sizeInBytes >= 0, "sizeInBytes is negative (%s)", sizeInBytes);
        if (sizeInBytes != 0) {
            SPILLED_BYTES.setOpaque(this, spilledBytes + sizeInBytes);
        }
    }

    public void setLatestMetrics(Metrics metrics)
    {
        this.metrics = requireNonNull(metrics, "metrics is null");
    }

    public void mergeLatestMetrics(Metrics additionalMetrics)
    {
        this.metrics = metrics.mergeWith(requireNonNull(additionalMetrics, "additionalMetrics is null"));
    }

    public void setLatestConnectorMetrics(Metrics metrics)
    {
        this.connectorMetrics = requireNonNull(metrics, "metrics is null");
    }

    public void setInfoSupplier(Supplier<? extends OperatorInfo> infoSupplier)
    {
        this.infoSupplier = requireNonNull(infoSupplier, "infoSupplier is null");
    }

    public void destroy()
    {
        freezeInfo();
        operatorMemory.closeAllSlots();
    }

    private void freezeInfo()
    {
        Supplier<? extends OperatorInfo> supplier = infoSupplier;
        if (supplier != null) {
            OperatorInfo info = supplier.get();
            infoSupplier = info == null ? null : () -> info;
        }
    }

    public long inputDataSize()
    {
        return (long) INPUT_DATA_SIZE.getOpaque(this);
    }

    public long inputPositions()
    {
        return (long) INPUT_POSITIONS.getOpaque(this);
    }

    public long outputDataSize()
    {
        return (long) OUTPUT_DATA_SIZE.getOpaque(this);
    }

    public long outputPositions()
    {
        return (long) OUTPUT_POSITIONS.getOpaque(this);
    }

    public long writerInputDataSize()
    {
        return (long) WRITER_INPUT_DATA_SIZE.getOpaque(this);
    }

    public long physicalWrittenDataSize()
    {
        return (long) PHYSICAL_WRITTEN_DATA_SIZE.getOpaque(this);
    }

    public OperatorStats toOperatorStats()
    {
        Supplier<? extends OperatorInfo> supplier = infoSupplier;
        OperatorInfo info = supplier == null ? null : supplier.get();

        long inputPositionsCount = (long) INPUT_POSITIONS.getOpaque(this);
        long addInputWall = (long) ADD_INPUT_WALL_NANOS.getOpaque(this);
        long addInputCpu = (long) ADD_INPUT_CPU_NANOS.getOpaque(this);
        long getOutputWall = (long) GET_OUTPUT_WALL_NANOS.getOpaque(this);
        long getOutputCpu = (long) GET_OUTPUT_CPU_NANOS.getOpaque(this);
        long finishWall = (long) FINISH_WALL_NANOS.getOpaque(this);
        long finishCpu = (long) FINISH_CPU_NANOS.getOpaque(this);

        double cpuSeconds = new Duration(addInputCpu + getOutputCpu + finishCpu, NANOSECONDS).convertTo(SECONDS).getValue();
        double wallSeconds = new Duration(addInputWall + getOutputWall + finishWall, NANOSECONDS).convertTo(SECONDS).getValue();
        Metrics operatorMetrics = metrics.mergeWith(new Metrics(ImmutableMap.of(
                INPUT_ROWS_DISTRIBUTION_METRIC, TDigestHistogram.fromValue(inputPositionsCount),
                CPU_TIME_DISTRIBUTION_METRIC, TDigestHistogram.fromValue(cpuSeconds),
                SCHEDULED_TIME_DISTRIBUTION_METRIC, TDigestHistogram.fromValue(wallSeconds))));

        return new OperatorStats(
                driverContext.getTaskId().stageId().id(),
                driverContext.getPipelineContext().getPipelineId(),
                operatorId,
                planNodeId,
                sourceId,
                operatorType,
                1,
                (long) ADD_INPUT_CALLS.getOpaque(this),
                new Duration(addInputWall, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(addInputCpu, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                DataSize.ofBytes((long) PHYSICAL_INPUT_DATA_SIZE.getOpaque(this)),
                (long) PHYSICAL_INPUT_POSITIONS.getOpaque(this),
                new Duration((long) PHYSICAL_INPUT_READ_TIME_NANOS.getOpaque(this), NANOSECONDS).convertToMostSuccinctTimeUnit(),
                DataSize.ofBytes((long) INTERNAL_NETWORK_INPUT_DATA_SIZE.getOpaque(this)),
                (long) INTERNAL_NETWORK_POSITIONS.getOpaque(this),
                DataSize.ofBytes((long) INPUT_DATA_SIZE.getOpaque(this)),
                inputPositionsCount,
                (double) inputPositionsCount * inputPositionsCount,
                (long) GET_OUTPUT_CALLS.getOpaque(this),
                new Duration(getOutputWall, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(getOutputCpu, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                DataSize.ofBytes((long) OUTPUT_DATA_SIZE.getOpaque(this)),
                (long) OUTPUT_POSITIONS.getOpaque(this),
                (long) DYNAMIC_FILTER_SPLITS_PROCESSED.getOpaque(this),
                operatorMetrics,
                connectorMetrics,
                Metrics.EMPTY,
                DataSize.ofBytes((long) PHYSICAL_WRITTEN_DATA_SIZE.getOpaque(this)),
                new Duration((long) BLOCKED_WALL_NANOS.getOpaque(this), NANOSECONDS).convertToMostSuccinctTimeUnit(),
                (long) FINISH_CALLS.getOpaque(this),
                new Duration(finishWall, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(finishCpu, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                DataSize.ofBytes(operatorMemory.usedBytesOpaque()),
                DataSize.ofBytes(0),
                DataSize.ofBytes(operatorMemory.peakBytesOpaque()),
                DataSize.ofBytes(0),
                DataSize.ofBytes((long) SPILLED_BYTES.getOpaque(this)),
                operatorMemory.blockedFuture().isDone() ? Optional.empty() : Optional.of(WAITING_FOR_MEMORY),
                info);
    }

    private final class OperatorSpillContext
            implements SpillContext
    {
        @Override
        public void updateBytes(long bytes)
        {
            if (bytes >= 0) {
                driverContext.reserveSpill(bytes);
                recordSpilledData(bytes);
            }
            else {
                driverContext.freeSpill(-bytes);
            }
        }

        @Override
        public void close()
        {
            throw new UnsupportedOperationException("OperatorSpillContext should not be closed directly");
        }
    }
}
