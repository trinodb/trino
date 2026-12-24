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

import com.google.common.collect.ImmutableList;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.V2OperatorMemory;
import io.trino.operator.DriverContext;
import io.trino.operator.OperatorStats;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/// Driver-scoped V2 memory lease and per-operator stats registry attached to
/// [DriverContext]. Remains attached after [DriverMemoryLease#close()] so
/// teardown snapshots in [DriverContext#finished()] observe final peaks,
/// timing, T-Digests, and metrics.
public final class V2DriverAccounting
{
    private final DriverContext driverContext;
    private final DriverMemoryLease memoryLease;
    private final CopyOnWriteArrayList<V2OperatorStats> operators = new CopyOnWriteArrayList<>();

    public V2DriverAccounting(DriverContext driverContext, DriverMemoryLease memoryLease)
    {
        this.driverContext = requireNonNull(driverContext, "driverContext is null");
        this.memoryLease = requireNonNull(memoryLease, "memoryLease is null");
    }

    public DriverMemoryLease memoryLease()
    {
        return memoryLease;
    }

    public V2OperatorStats addOperator(int operatorId, PlanNodeId planNodeId, Optional<PlanNodeId> sourceId, String operatorType)
    {
        checkArgument(operatorId >= 0, "operatorId is negative");
        for (V2OperatorStats existing : operators) {
            checkArgument(operatorId != existing.operatorId(), "Operator stats already exist for operatorId %s", operatorId);
        }
        V2OperatorMemory operatorMemory = memoryLease.newOperatorMemory(operatorId);
        V2OperatorStats stats = new V2OperatorStats(driverContext, operatorId, planNodeId, sourceId, operatorType, operatorMemory);
        operators.add(stats);
        return stats;
    }

    public List<V2OperatorStats> operators()
    {
        return ImmutableList.copyOf(operators);
    }

    public List<OperatorStats> getOperatorStats()
    {
        return operators.stream()
                .map(V2OperatorStats::toOperatorStats)
                .collect(toImmutableList());
    }

    public long getMemoryUsage()
    {
        return memoryLease.driverUsedBytesOpaque();
    }

    public long getInputDataSize()
    {
        return operators.isEmpty() ? 0 : operators.getFirst().inputDataSize();
    }

    public long getInputPositions()
    {
        return operators.isEmpty() ? 0 : operators.getFirst().inputPositions();
    }

    public long getOutputDataSize()
    {
        return operators.isEmpty() ? 0 : operators.getLast().outputDataSize();
    }

    public long getOutputPositions()
    {
        return operators.isEmpty() ? 0 : operators.getLast().outputPositions();
    }

    public long getWriterInputDataSize()
    {
        long total = 0;
        for (V2OperatorStats operator : operators) {
            total += operator.writerInputDataSize();
        }
        return total;
    }

    public long getPhysicalWrittenDataSize()
    {
        long total = 0;
        for (V2OperatorStats operator : operators) {
            total += operator.physicalWrittenDataSize();
        }
        return total;
    }
}
