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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.inject.Inject;
import com.sun.management.UnixOperatingSystemMXBean;
import io.airlift.units.DataSize;
import io.trino.FeaturesConfig;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.TieredSpillConfig;
import io.trino.memory.NodeMemoryConfig.V2BudgetMode;
import io.trino.spi.memory.MemoryPoolInfo;

import java.lang.management.ManagementFactory;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static com.google.common.base.Verify.verify;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.lang.Math.clamp;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public final class LocalMemoryManager
{
    private static final long DEFAULT_MAX_MAINTENANCE_HEADROOM_BYTES = DataSize.of(256, MEGABYTE).toBytes();

    private final MemoryPool memoryPool;
    private final MaintenanceHeadroom maintenanceHeadroom;
    private volatile BooleanSupplier reclaimingMemory = () -> false;

    private static final Supplier<Integer> AVAILABLE_PROCESSORS = Suppliers
            .memoizeWithExpiration(Runtime.getRuntime()::availableProcessors, 30, TimeUnit.SECONDS);

    // Clamp value because according to the documentation: if the recent CPU usage is not available, the method returns a negative value.
    private static final Supplier<Double> SYSTEM_CPU_LOAD = Suppliers
            .memoizeWithExpiration(() -> clamp(((UnixOperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean()).getCpuLoad(), 0.0, 1.0), 5, TimeUnit.SECONDS);

    @Inject
    public LocalMemoryManager(NodeMemoryConfig config, TaskManagerConfig taskManagerConfig, FeaturesConfig featuresConfig, TieredSpillConfig tieredSpillConfig)
    {
        this(config, taskManagerConfig, featuresConfig, tieredSpillConfig, Runtime.getRuntime().maxMemory());
    }

    @VisibleForTesting
    public LocalMemoryManager(NodeMemoryConfig config)
    {
        this(config, new TaskManagerConfig(), new FeaturesConfig(), new TieredSpillConfig(), Runtime.getRuntime().maxMemory());
    }

    @VisibleForTesting
    public LocalMemoryManager(NodeMemoryConfig config, long availableMemory)
    {
        this(config, new TaskManagerConfig(), new FeaturesConfig(), new TieredSpillConfig(), availableMemory);
    }

    @VisibleForTesting
    public LocalMemoryManager(NodeMemoryConfig config, TaskManagerConfig taskManagerConfig, long availableMemory)
    {
        this(config, taskManagerConfig, new FeaturesConfig(), new TieredSpillConfig(), availableMemory);
    }

    @VisibleForTesting
    public LocalMemoryManager(NodeMemoryConfig config, TaskManagerConfig taskManagerConfig, FeaturesConfig featuresConfig, TieredSpillConfig tieredSpillConfig, long availableMemory)
    {
        requireNonNull(config, "config is null");
        requireNonNull(taskManagerConfig, "taskManagerConfig is null");
        requireNonNull(featuresConfig, "featuresConfig is null");
        requireNonNull(tieredSpillConfig, "tieredSpillConfig is null");
        long limitPerQuery = fixedLimitPerQuery(config, taskManagerConfig);
        validateHeapHeadroom(config, limitPerQuery, availableMemory);
        long totalPoolBytes = availableMemory - config.getHeapHeadroom().toBytes();
        verify(totalPoolBytes > 0, "memory pool size is 0");

        Optional<DataSize> configuredHeadroom = config.getMaintenanceHeadroom();
        if (!taskManagerConfig.isV2ExecutionEnabled()) {
            // Only V2 spills draw on the headroom, so without V2 the pool stays whole even when headroom is configured
            memoryPool = new MemoryPool(DataSize.ofBytes(totalPoolBytes));
            maintenanceHeadroom = MaintenanceHeadroom.NONE;
        }
        else if (configuredHeadroom.isPresent()) {
            long headroomBytes = configuredHeadroom.get().toBytes();
            if (headroomBytes >= totalPoolBytes) {
                throw new IllegalArgumentException(format(
                        "Invalid memory configuration. Maintenance headroom (%s) must be smaller than the memory pool size (%s)",
                        headroomBytes,
                        totalPoolBytes));
            }
            if (headroomBytes > totalPoolBytes - limitPerQuery) {
                throw new IllegalArgumentException(format(
                        "Invalid memory configuration. The sum of max query memory per node (%s), heap headroom (%s) and maintenance headroom (%s) cannot be larger than the available heap memory (%s)",
                        limitPerQuery,
                        config.getHeapHeadroom().toBytes(),
                        headroomBytes,
                        availableMemory));
            }
            memoryPool = new MemoryPool(DataSize.ofBytes(totalPoolBytes - headroomBytes));
            maintenanceHeadroom = headroomBytes == 0 ? MaintenanceHeadroom.NONE : new MaintenanceHeadroom(headroomBytes);
        }
        else if (!featuresConfig.getSpillerSpillPaths().isEmpty() || tieredSpillConfig.isEnabled()) {
            long headroomBytes = defaultMaintenanceHeadroomBytes(totalPoolBytes);
            memoryPool = new MemoryPool(DataSize.ofBytes(totalPoolBytes - headroomBytes));
            maintenanceHeadroom = headroomBytes == 0 ? MaintenanceHeadroom.NONE : new MaintenanceHeadroom(headroomBytes);
        }
        else {
            // Without spill paths or tiered spill no V2 operator spills, so nothing would draw on the headroom
            memoryPool = new MemoryPool(DataSize.ofBytes(totalPoolBytes));
            maintenanceHeadroom = MaintenanceHeadroom.NONE;
        }
    }

    // Does not depend on the limit per query, because a query that can use the whole pool needs the headroom the most
    private static long defaultMaintenanceHeadroomBytes(long totalPoolBytes)
    {
        return Math.min(DEFAULT_MAX_MAINTENANCE_HEADROOM_BYTES, totalPoolBytes / 10);
    }

    // Returns 0 for an elastic budget without a configured limit, because it follows the size of the pool
    private static long fixedLimitPerQuery(NodeMemoryConfig config, TaskManagerConfig taskManagerConfig)
    {
        if (taskManagerConfig.isV2ExecutionEnabled() && config.getV2BudgetMode() == V2BudgetMode.ELASTIC) {
            return config.configuredMaxQueryMemoryPerNode().map(DataSize::toBytes).orElse(0L);
        }
        return config.getMaxQueryMemoryPerNode().toBytes();
    }

    private static void validateHeapHeadroom(NodeMemoryConfig config, long limitPerQuery, long availableMemory)
    {
        long heapHeadroom = config.getHeapHeadroom().toBytes();
        // (availableMemory - limitPerQuery) bytes will be available for the memory pool and the
        // headroom/untracked allocations, so the heapHeadroom cannot be larger than that space.
        if (heapHeadroom < 0 || heapHeadroom + limitPerQuery > availableMemory) {
            throw new IllegalArgumentException(
                    format("Invalid memory configuration. The sum of max query memory per node (%s) and heap headroom (%s) cannot be larger than the available heap memory (%s)",
                            limitPerQuery,
                            heapHeadroom,
                            availableMemory));
        }
    }

    public MemoryInfo getInfo()
    {
        MemoryPoolInfo pool = memoryPool.getInfo();
        return new MemoryInfo(AVAILABLE_PROCESSORS.get(), SYSTEM_CPU_LOAD.get(), pool, reclaimingMemory.getAsBoolean() && pool.getFreeBytes() <= 0);
    }

    /**
     * Sets the check for whether queries free memory when the pool is exhausted.
     */
    public void setReclaimingMemorySupplier(BooleanSupplier reclaimingMemory)
    {
        this.reclaimingMemory = requireNonNull(reclaimingMemory, "reclaimingMemory is null");
    }

    public MemoryPool getMemoryPool()
    {
        return memoryPool;
    }

    public MaintenanceHeadroom getMaintenanceHeadroom()
    {
        return maintenanceHeadroom;
    }
}
