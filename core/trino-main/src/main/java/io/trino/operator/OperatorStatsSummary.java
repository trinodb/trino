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
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.stats.TDigest;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.operator.ResourceUsageTimeSeriesRecorder.ResourceUsageTimeSeriesSnapshot;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Mergeable;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

@ThreadSafe
final class OperatorStatsSummary
{
    static final double NANOS_PER_SECOND = 1_000_000_000.0;

    private final int stageId;
    private final int pipelineId;
    private final int operatorId;
    private final PlanNodeId planNodeId;
    private final Optional<PlanNodeId> sourceId;
    private final String operatorType;

    @GuardedBy("this")
    private long totalDrivers;

    @GuardedBy("this")
    private long addInputCalls;
    @GuardedBy("this")
    private long addInputWallNanos;
    @GuardedBy("this")
    private long addInputCpuNanos;
    @GuardedBy("this")
    private long physicalInputDataSize;
    @GuardedBy("this")
    private long physicalInputPositions;
    @GuardedBy("this")
    private long physicalInputReadTimeNanos;
    @GuardedBy("this")
    private long internalNetworkInputDataSize;
    @GuardedBy("this")
    private long internalNetworkInputPositions;
    @GuardedBy("this")
    private long inputDataSize;
    @GuardedBy("this")
    private long inputPositions;
    @GuardedBy("this")
    private double sumSquaredInputPositions;

    @GuardedBy("this")
    private long getOutputCalls;
    @GuardedBy("this")
    private long getOutputWallNanos;
    @GuardedBy("this")
    private long getOutputCpuNanos;
    @GuardedBy("this")
    private long outputDataSize;
    @GuardedBy("this")
    private long outputPositions;

    @GuardedBy("this")
    private long dynamicFilterSplitsProcessed;

    @GuardedBy("this")
    private final TDigest inputRowsDistribution = new TDigest();
    @GuardedBy("this")
    private final TDigest cpuTimeDistribution = new TDigest();
    @GuardedBy("this")
    private final TDigest scheduledTimeDistribution = new TDigest();
    @GuardedBy("this")
    private ResourceUsageTimeSeriesSnapshot timeSeries = ResourceUsageTimeSeriesSnapshot.EMPTY;
    @GuardedBy("this")
    private Metrics customMetrics = Metrics.EMPTY;
    @GuardedBy("this")
    private Metrics connectorMetrics = Metrics.EMPTY;

    @GuardedBy("this")
    private long physicalWrittenDataSize;
    @GuardedBy("this")
    private long blockedWallNanos;

    @GuardedBy("this")
    private long finishCalls;
    @GuardedBy("this")
    private long finishWallNanos;
    @GuardedBy("this")
    private long finishCpuNanos;

    @GuardedBy("this")
    private long userMemoryReservation;
    @GuardedBy("this")
    private long revocableMemoryReservation;
    @GuardedBy("this")
    private long peakUserMemoryReservation;
    @GuardedBy("this")
    private long peakRevocableMemoryReservation;

    @GuardedBy("this")
    private long spilledDataSize;

    @GuardedBy("this")
    private Optional<BlockedReason> blockedReason = Optional.empty();

    @Nullable
    @GuardedBy("this")
    private OperatorInfo info;

    OperatorStatsSummary(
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

    public synchronized void add(
            String operatorType,
            long addInputCalls,
            long addInputWallNanos,
            long addInputCpuNanos,
            long physicalInputDataSize,
            long physicalInputPositions,
            long physicalInputReadTimeNanos,
            long internalNetworkInputDataSize,
            long internalNetworkInputPositions,
            long inputDataSize,
            long inputPositionsCount,
            long getOutputCalls,
            long getOutputWallNanos,
            long getOutputCpuNanos,
            long outputDataSize,
            long outputPositions,
            long dynamicFilterSplitsProcessed,
            Metrics operatorMetrics,
            Metrics operatorConnectorMetrics,
            ResourceUsageTimeSeriesSnapshot timeSeriesSnapshot,
            long physicalWrittenDataSize,
            long blockedWallNanos,
            long finishCalls,
            long finishWallNanos,
            long finishCpuNanos,
            long userMemoryReservation,
            long revocableMemoryReservation,
            long peakUserMemoryReservation,
            long peakRevocableMemoryReservation,
            long spilledDataSize,
            Optional<BlockedReason> operatorBlockedReason,
            @Nullable OperatorInfo operatorInfo)
    {
        checkArgument(operatorType.equals(this.operatorType), "Expected operatorType to be %s but was %s", this.operatorType, operatorType);

        this.addInputCalls += addInputCalls;
        this.addInputWallNanos += addInputWallNanos;
        this.addInputCpuNanos += addInputCpuNanos;
        this.physicalInputDataSize += physicalInputDataSize;
        this.physicalInputPositions += physicalInputPositions;
        this.physicalInputReadTimeNanos += physicalInputReadTimeNanos;
        this.internalNetworkInputDataSize += internalNetworkInputDataSize;
        this.internalNetworkInputPositions += internalNetworkInputPositions;
        this.inputDataSize += inputDataSize;
        inputPositions += inputPositionsCount;
        sumSquaredInputPositions += (double) inputPositionsCount * inputPositionsCount;

        this.getOutputCalls += getOutputCalls;
        this.getOutputWallNanos += getOutputWallNanos;
        this.getOutputCpuNanos += getOutputCpuNanos;
        this.outputDataSize += outputDataSize;
        this.outputPositions += outputPositions;

        this.dynamicFilterSplitsProcessed += dynamicFilterSplitsProcessed;

        inputRowsDistribution.add(inputPositionsCount);
        cpuTimeDistribution.add((addInputCpuNanos + getOutputCpuNanos + finishCpuNanos) / NANOS_PER_SECOND);
        scheduledTimeDistribution.add((addInputWallNanos + getOutputWallNanos + finishWallNanos) / NANOS_PER_SECOND);

        if (!timeSeriesSnapshot.isEmpty()) {
            timeSeries = timeSeries.mergeWith(timeSeriesSnapshot);
        }
        if (!operatorMetrics.getMetrics().isEmpty()) {
            customMetrics = customMetrics.mergeWith(operatorMetrics);
        }
        if (!operatorConnectorMetrics.getMetrics().isEmpty()) {
            connectorMetrics = connectorMetrics.mergeWith(operatorConnectorMetrics);
        }

        this.physicalWrittenDataSize += physicalWrittenDataSize;
        this.blockedWallNanos += blockedWallNanos;

        this.finishCalls += finishCalls;
        this.finishWallNanos += finishWallNanos;
        this.finishCpuNanos += finishCpuNanos;

        this.userMemoryReservation += userMemoryReservation;
        this.revocableMemoryReservation += revocableMemoryReservation;
        this.peakUserMemoryReservation = max(this.peakUserMemoryReservation, peakUserMemoryReservation);
        this.peakRevocableMemoryReservation = max(this.peakRevocableMemoryReservation, peakRevocableMemoryReservation);

        this.spilledDataSize += spilledDataSize;

        if (operatorBlockedReason.isPresent()) {
            blockedReason = operatorBlockedReason;
        }

        // Non-mergeable operator info only survives when a single driver completes.
        if (totalDrivers == 0) {
            info = operatorInfo;
        }
        else if (!(info instanceof Mergeable<?>)) {
            info = null;
        }
        else if (operatorInfo != null) {
            verify(info.getClass() == operatorInfo.getClass(), "Cannot merge operator infos: %s and %s", info, operatorInfo);
            info = mergeInfo(info, operatorInfo);
        }

        totalDrivers++;
    }

    @Nullable
    public synchronized OperatorStats build(Metrics pipelineLevelMetrics)
    {
        if (totalDrivers == 0) {
            return null;
        }

        Metrics builtMetrics = OperatorContext.mergeWithStandardMetrics(
                customMetrics,
                new TDigestHistogram(TDigest.copyOf(inputRowsDistribution)),
                new TDigestHistogram(TDigest.copyOf(cpuTimeDistribution)),
                new TDigestHistogram(TDigest.copyOf(scheduledTimeDistribution)),
                timeSeries);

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
                connectorMetrics,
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
    private static OperatorInfo mergeInfo(OperatorInfo base, OperatorInfo other)
    {
        return ((Mergeable<OperatorInfo>) base).mergeWith(ImmutableList.of(other));
    }
}
