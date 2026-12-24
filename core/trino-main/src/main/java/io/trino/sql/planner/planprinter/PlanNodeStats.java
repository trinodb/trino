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
package io.trino.sql.planner.planprinter;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.spi.Mergeable;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.util.MoreMaps.mergeMaps;
import static java.lang.Double.max;
import static java.lang.Math.sqrt;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public class PlanNodeStats
        implements Mergeable<PlanNodeStats>
{
    private final PlanNodeId planNodeId;

    private final Duration planNodeScheduledTime;
    private final Duration planNodeCpuTime;
    private final Duration planNodeBlockedTime;
    private final long planNodeInputPositions;
    private final DataSize planNodeInputDataSize;
    private final DataSize planNodePhysicalInputDataSize;
    private final Duration planNodePhysicalInputReadTime;
    private final long planNodeOutputPositions;
    private final DataSize planNodeOutputDataSize;
    private final DataSize planNodeSpilledDataSize;

    protected final Map<String, BasicOperatorStats> operatorStats;
    private final Metrics outputOperatorMetrics;

    PlanNodeStats(
            PlanNodeId planNodeId,
            Duration planNodeScheduledTime,
            Duration planNodeCpuTime,
            Duration planNodeBlockedTime,
            long planNodeInputPositions,
            DataSize planNodeInputDataSize,
            DataSize planNodePhysicalInputDataSize,
            Duration planNodePhysicalInputReadTime,
            long planNodeOutputPositions,
            DataSize planNodeOutputDataSize,
            DataSize planNodeSpilledDataSize,
            Map<String, BasicOperatorStats> operatorStats,
            Metrics outputOperatorMetrics)
    {
        this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");

        this.planNodeScheduledTime = requireNonNull(planNodeScheduledTime, "planNodeScheduledTime is null");
        this.planNodeCpuTime = requireNonNull(planNodeCpuTime, "planNodeCpuTime is null");
        this.planNodeBlockedTime = requireNonNull(planNodeBlockedTime, "planNodeBlockedTime is null");
        this.planNodeInputPositions = planNodeInputPositions;
        this.planNodePhysicalInputDataSize = planNodePhysicalInputDataSize;
        this.planNodePhysicalInputReadTime = planNodePhysicalInputReadTime;
        this.planNodeInputDataSize = planNodeInputDataSize;
        this.planNodeOutputPositions = planNodeOutputPositions;
        this.planNodeOutputDataSize = planNodeOutputDataSize;
        this.planNodeSpilledDataSize = requireNonNull(planNodeSpilledDataSize, "planNodeSpilledDataSize is null");
        this.operatorStats = ImmutableMap.copyOf(requireNonNull(operatorStats, "operatorStats is null"));
        this.outputOperatorMetrics = requireNonNull(outputOperatorMetrics, "outputOperatorMetrics is null");
    }

    private static double computedStdDev(double sumSquared, double sum, long n)
    {
        double average = sum / n;
        double variance = (sumSquared - 2 * sum * average + average * average * n) / n;
        // variance might be negative because of numeric inaccuracy, therefore we need to use max
        return sqrt(max(variance, 0d));
    }

    public PlanNodeId getPlanNodeId()
    {
        return planNodeId;
    }

    public Duration getPlanNodeScheduledTime()
    {
        return planNodeScheduledTime;
    }

    public Duration getPlanNodeCpuTime()
    {
        return planNodeCpuTime;
    }

    public Duration getPlanNodeBlockedTime()
    {
        return planNodeBlockedTime;
    }

    public Set<String> getOperatorTypes()
    {
        return operatorStats.keySet();
    }

    public long getPlanNodeInputPositions()
    {
        return planNodeInputPositions;
    }

    public DataSize getPlanNodeInputDataSize()
    {
        return planNodeInputDataSize;
    }

    public DataSize getPlanNodePhysicalInputDataSize()
    {
        return planNodePhysicalInputDataSize;
    }

    public Duration getPlanNodePhysicalInputReadTime()
    {
        return planNodePhysicalInputReadTime;
    }

    public long getPlanNodeOutputPositions()
    {
        return planNodeOutputPositions;
    }

    public DataSize getPlanNodeOutputDataSize()
    {
        return planNodeOutputDataSize;
    }

    public DataSize getPlanNodeSpilledDataSize()
    {
        return planNodeSpilledDataSize;
    }

    public Map<String, Double> getOperatorInputPositionsAverages()
    {
        return operatorStats.entrySet().stream()
                .collect(toImmutableMap(
                        Entry::getKey,
                        entry -> (double) entry.getValue().getInputPositions() / operatorStats.get(entry.getKey()).getTotalDrivers()));
    }

    public Map<String, Double> getOperatorInputPositionsStdDevs()
    {
        return operatorStats.entrySet().stream()
                .collect(toImmutableMap(
                        Entry::getKey,
                        entry -> computedStdDev(
                                entry.getValue().getSumSquaredInputPositions(),
                                entry.getValue().getInputPositions(),
                                entry.getValue().getTotalDrivers())));
    }

    public Map<String, BasicOperatorStats> getOperatorStats()
    {
        return operatorStats;
    }

    public Metrics getOutputOperatorMetrics()
    {
        return outputOperatorMetrics;
    }

    @Override
    public PlanNodeStats mergeWith(PlanNodeStats other)
    {
        checkArgument(planNodeId.equals(other.getPlanNodeId()), "planNodeIds do not match. %s != %s", planNodeId, other.getPlanNodeId());

        long planNodeInputPositions = this.planNodeInputPositions + other.planNodeInputPositions;
        DataSize planNodeInputDataSize = succinctBytes(this.planNodeInputDataSize.toBytes() + other.planNodeInputDataSize.toBytes());
        long planNodeOutputPositions = this.planNodeOutputPositions + other.planNodeOutputPositions;
        DataSize planNodeOutputDataSize = succinctBytes(this.planNodeOutputDataSize.toBytes() + other.planNodeOutputDataSize.toBytes());

        Map<String, BasicOperatorStats> operatorStats = mergeMaps(this.operatorStats, other.operatorStats, BasicOperatorStats::merge);

        return new PlanNodeStats(
                planNodeId,
                new Duration(planNodeScheduledTime.toMillis() + other.getPlanNodeScheduledTime().toMillis(), MILLISECONDS),
                new Duration(planNodeCpuTime.toMillis() + other.getPlanNodeCpuTime().toMillis(), MILLISECONDS),
                new Duration(planNodeBlockedTime.toMillis() + other.getPlanNodeBlockedTime().toMillis(), MILLISECONDS),
                planNodeInputPositions,
                planNodeInputDataSize,
                succinctBytes(this.planNodePhysicalInputDataSize.toBytes() + other.planNodePhysicalInputDataSize.toBytes()),
                new Duration(planNodePhysicalInputReadTime.toMillis() + other.getPlanNodePhysicalInputReadTime().toMillis(), MILLISECONDS),
                planNodeOutputPositions,
                planNodeOutputDataSize,
                succinctBytes(this.planNodeSpilledDataSize.toBytes() + other.planNodeSpilledDataSize.toBytes()),
                operatorStats,
                outputOperatorMetrics.mergeWith(other.outputOperatorMetrics));
    }

    @Override
    public PlanNodeStats mergeWith(List<PlanNodeStats> others)
    {
        long planNodeInputPositions = this.planNodeInputPositions;
        long planNodeOutputPositions = this.planNodeOutputPositions;
        long planNodeInputDataSizeBytes = planNodeInputDataSize.toBytes();
        long planNodeOutputDataSizeBytes = planNodeOutputDataSize.toBytes();
        long planNodePhysicalInputDataSizeBytes = planNodePhysicalInputDataSize.toBytes();
        long planNodeSpilledDataSizeBytes = planNodeSpilledDataSize.toBytes();
        long planNodeScheduledTimeMillis = planNodeScheduledTime.toMillis();
        long planNodeCpuTimeMillis = planNodeCpuTime.toMillis();
        long planNodeBlockedTimeMillis = planNodeBlockedTime.toMillis();
        double planNodePhysicalInputReadNanos = planNodePhysicalInputReadTime.getValue(NANOSECONDS);
        ListMultimap<String, BasicOperatorStats> groupedOperatorStats = ArrayListMultimap.create();
        for (Entry<String, BasicOperatorStats> entry : this.operatorStats.entrySet()) {
            groupedOperatorStats.put(entry.getKey(), entry.getValue());
        }
        Metrics.Accumulator outputOperatorMetricsAccumulator = Metrics.accumulator().add(outputOperatorMetrics);

        for (PlanNodeStats other : others) {
            checkArgument(planNodeId.equals(other.getPlanNodeId()), "planNodeIds do not match. %s != %s", planNodeId, other.getPlanNodeId());
            planNodeInputPositions += other.planNodeInputPositions;
            planNodeOutputPositions += other.planNodeOutputPositions;
            planNodeScheduledTimeMillis += other.planNodeScheduledTime.toMillis();
            planNodeCpuTimeMillis += other.planNodeCpuTime.toMillis();
            planNodeBlockedTimeMillis += other.planNodeBlockedTime.toMillis();
            planNodePhysicalInputReadNanos += other.planNodePhysicalInputReadTime.getValue(NANOSECONDS);
            planNodePhysicalInputDataSizeBytes += other.planNodePhysicalInputDataSize.toBytes();
            planNodeInputDataSizeBytes += other.planNodeInputDataSize.toBytes();
            planNodeOutputDataSizeBytes += other.planNodeOutputDataSize.toBytes();
            planNodeSpilledDataSizeBytes += other.planNodeSpilledDataSize.toBytes();
            for (Entry<String, BasicOperatorStats> entry : other.operatorStats.entrySet()) {
                groupedOperatorStats.put(entry.getKey(), entry.getValue());
            }
            outputOperatorMetricsAccumulator.add(other.outputOperatorMetrics);
        }

        ImmutableMap.Builder<String, BasicOperatorStats> mergedOperatorStatsBuilder = ImmutableMap.builder();
        for (String key : groupedOperatorStats.keySet()) {
            mergedOperatorStatsBuilder.put(key, BasicOperatorStats.merge(groupedOperatorStats.get(key)));
        }

        return new PlanNodeStats(
                planNodeId,
                new Duration(planNodeScheduledTimeMillis, MILLISECONDS),
                new Duration(planNodeCpuTimeMillis, MILLISECONDS),
                new Duration(planNodeBlockedTimeMillis, MILLISECONDS),
                planNodeInputPositions,
                succinctBytes(planNodeInputDataSizeBytes),
                succinctBytes(planNodePhysicalInputDataSizeBytes),
                new Duration(planNodePhysicalInputReadNanos, NANOSECONDS),
                planNodeOutputPositions,
                succinctBytes(planNodeOutputDataSizeBytes),
                succinctBytes(planNodeSpilledDataSizeBytes),
                mergedOperatorStatsBuilder.buildOrThrow(),
                outputOperatorMetricsAccumulator.get());
    }
}
