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

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.DefunctConfig;
import io.airlift.units.DataSize;
import io.trino.plugin.base.configuration.HeapSizeParser;
import jakarta.validation.constraints.NotNull;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

// This is separate from MemoryManagerConfig because it's difficult to test the default value of maxQueryMemoryPerNode
@DefunctConfig({
        "deprecated.legacy-system-pool-enabled",
        "experimental.reserved-pool-disabled",
        "experimental.reserved-pool-enabled",
        "query.max-total-memory-per-node",
        "query.max-memory-per-task",
})
public class NodeMemoryConfig
{
    public enum V2BudgetMode
    {
        FIXED,
        ELASTIC,
    }

    public enum V2PressureAction
    {
        EVACUATE,
        KILL,
    }

    private static final DataSize DEFAULT_MAX_QUERY_MEMORY_PER_NODE = HeapSizeParser.DEFAULT.parse("30%");

    private Optional<DataSize> configuredMaxQueryMemoryPerNode = Optional.empty();
    private DataSize heapHeadroom = HeapSizeParser.DEFAULT.parse("30%");
    private Optional<DataSize> maintenanceHeadroom = Optional.empty();
    private V2BudgetMode v2BudgetMode = V2BudgetMode.FIXED;
    private V2PressureAction v2PressureAction = V2PressureAction.EVACUATE;

    @NotNull
    public DataSize getMaxQueryMemoryPerNode()
    {
        return configuredMaxQueryMemoryPerNode.orElse(DEFAULT_MAX_QUERY_MEMORY_PER_NODE);
    }

    @Config("query.max-memory-per-node")
    public NodeMemoryConfig setMaxQueryMemoryPerNode(String maxQueryMemoryPerNode)
    {
        this.configuredMaxQueryMemoryPerNode = Optional.of(HeapSizeParser.DEFAULT.parse(maxQueryMemoryPerNode));
        return this;
    }

    /**
     * The limit that the operator chose. An elastic budget is limited by it, but not by the default.
     */
    public Optional<DataSize> configuredMaxQueryMemoryPerNode()
    {
        return configuredMaxQueryMemoryPerNode;
    }

    @NotNull
    public DataSize getHeapHeadroom()
    {
        return heapHeadroom;
    }

    @Config("memory.heap-headroom-per-node")
    @ConfigDescription("The amount of heap memory to set aside as headroom/buffer (e.g., for untracked allocations)")
    public NodeMemoryConfig setHeapHeadroom(String heapHeadroom)
    {
        this.heapHeadroom = HeapSizeParser.DEFAULT.parse(heapHeadroom);
        return this;
    }

    @NotNull
    public Optional<DataSize> getMaintenanceHeadroom()
    {
        return maintenanceHeadroom;
    }

    @Config("experimental.v2-maintenance-headroom")
    @ConfigDescription("Memory carved out of the node memory pool for V2 spill writes, compaction and run merges. Ignored when experimental.v2-execution-enabled is false. When unset and spill paths are configured or tiered spill is enabled, the smaller of 256MB and 10% of the pool is carved instead")
    public NodeMemoryConfig setMaintenanceHeadroom(DataSize maintenanceHeadroom)
    {
        this.maintenanceHeadroom = Optional.ofNullable(maintenanceHeadroom);
        return this;
    }

    @NotNull
    public V2BudgetMode getV2BudgetMode()
    {
        return v2BudgetMode;
    }

    @Config("experimental.v2-budget-mode")
    @ConfigDescription("Initial per-query budget policy for V2 execution: FIXED uses query.max-memory-per-node; ELASTIC lets V2 queries that can spill use the whole worker pool unless a limit per node is set, and shrinks them under memory pressure. The tasks of these queries that run on the stock engine have the same limit")
    public NodeMemoryConfig setV2BudgetMode(V2BudgetMode v2BudgetMode)
    {
        this.v2BudgetMode = requireNonNull(v2BudgetMode, "v2BudgetMode is null");
        return this;
    }

    @NotNull
    public V2PressureAction getV2PressureAction()
    {
        return v2PressureAction;
    }

    @Config("experimental.v2-pressure-action")
    @ConfigDescription("Action taken on V2 queries under worker memory pool pressure: EVACUATE shrinks victim budgets to spill; KILL fails the largest V2 query when the pool is exhausted and that query is also the largest memory consumer on the worker")
    public NodeMemoryConfig setV2PressureAction(V2PressureAction v2PressureAction)
    {
        this.v2PressureAction = requireNonNull(v2PressureAction, "v2PressureAction is null");
        return this;
    }
}
