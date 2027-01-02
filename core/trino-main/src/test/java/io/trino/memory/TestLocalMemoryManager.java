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

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.FeaturesConfig;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.TieredSpillConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.NodeMemoryConfig.V2BudgetMode.ELASTIC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestLocalMemoryManager
{
    @Test
    public void testNotEnoughAvailableMemory()
    {
        NodeMemoryConfig config = new NodeMemoryConfig()
                .setHeapHeadroom("1MB")
                .setMaxQueryMemoryPerNode("4MB");

        // 4 MB heap is not sufficient for 1 MB heap headroom and 4 MB query.max-memory-per-node
        assertThatThrownBy(() -> new LocalMemoryManager(config, DataSize.of(4, MEGABYTE).toBytes()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageMatching("Invalid memory configuration\\. The sum of max query memory per node .* and heap headroom .*" +
                        "cannot be larger than the available heap memory .*");
    }

    @ParameterizedTest
    @CsvSource({
            "false, false, false, false",
            "false, true,  true,  false",
            "true,  false, false, false",
            "true,  true,  false, true",
            "true,  false, true,  true",
    })
    public void testStartupHeadroomCarveOutPolicy(boolean v2Enabled, boolean spillPathsConfigured, boolean tieredSpillEnabled, boolean expectEagerCarve)
    {
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig().setV2ExecutionEnabled(v2Enabled);
        FeaturesConfig featuresConfig = spillPathsConfigured ? spillPathsConfig() : new FeaturesConfig();
        TieredSpillConfig tieredSpillConfig = new TieredSpillConfig().setEnabled(tieredSpillEnabled);

        // Below 2.56 GiB pool: 10% rule applies when carved eagerly
        NodeMemoryConfig smallConfig = new NodeMemoryConfig()
                .setHeapHeadroom("200MB")
                .setMaxQueryMemoryPerNode("400MB");
        long smallAvailable = DataSize.of(1, GIGABYTE).toBytes();
        long smallTotalPool = smallAvailable - DataSize.of(200, MEGABYTE).toBytes();
        long smallExpected = expectEagerCarve ? smallTotalPool / 10 : 0;
        LocalMemoryManager smallManager = new LocalMemoryManager(smallConfig, taskManagerConfig, featuresConfig, tieredSpillConfig, smallAvailable);
        assertThat(smallManager.getMaintenanceHeadroom().maxBytes()).isEqualTo(smallExpected);
        assertThat(smallManager.getMemoryPool().getMaxBytes()).isEqualTo(smallTotalPool - smallExpected);
        assertThat(smallManager.getMemoryPool().getFreeBytes()).isEqualTo(smallManager.getMemoryPool().getMaxBytes());
        if (!expectEagerCarve) {
            assertThat(smallManager.getMaintenanceHeadroom()).isSameAs(MaintenanceHeadroom.NONE);
            assertThat(smallManager.getMaintenanceHeadroom().maxTicketBytes()).isZero();
        }

        // Above 2.56 GiB pool: 256 MiB cap applies when carved eagerly
        NodeMemoryConfig largeConfig = new NodeMemoryConfig()
                .setHeapHeadroom("1GB")
                .setMaxQueryMemoryPerNode("2GB");
        long largeAvailable = DataSize.of(10, GIGABYTE).toBytes();
        long largeTotalPool = largeAvailable - DataSize.of(1, GIGABYTE).toBytes();
        long largeExpected = expectEagerCarve ? DataSize.of(256, MEGABYTE).toBytes() : 0;
        LocalMemoryManager largeManager = new LocalMemoryManager(largeConfig, taskManagerConfig, featuresConfig, tieredSpillConfig, largeAvailable);
        assertThat(largeManager.getMaintenanceHeadroom().maxBytes()).isEqualTo(largeExpected);
        assertThat(largeManager.getMemoryPool().getMaxBytes()).isEqualTo(largeTotalPool - largeExpected);
    }

    @Test
    public void testExplicitMaintenanceHeadroomConfig()
    {
        long available = DataSize.of(1, GIGABYTE).toBytes();
        long totalPool = available - DataSize.of(200, MEGABYTE).toBytes();

        // Explicit nonzero carves eagerly with V2 on, even without spill paths
        NodeMemoryConfig explicitConfig = new NodeMemoryConfig()
                .setHeapHeadroom("200MB")
                .setMaxQueryMemoryPerNode("400MB")
                .setMaintenanceHeadroom(DataSize.of(64, MEGABYTE));
        LocalMemoryManager manager = new LocalMemoryManager(explicitConfig, new TaskManagerConfig().setV2ExecutionEnabled(true), available);
        assertThat(manager.getMaintenanceHeadroom().maxBytes()).isEqualTo(DataSize.of(64, MEGABYTE).toBytes());
        assertThat(manager.getMemoryPool().getMaxBytes()).isEqualTo(totalPool - DataSize.of(64, MEGABYTE).toBytes());

        // With V2 off, the pool stays uncarved even with headroom set
        LocalMemoryManager stock = new LocalMemoryManager(explicitConfig, new TaskManagerConfig(), available);
        assertThat(stock.getMaintenanceHeadroom()).isSameAs(MaintenanceHeadroom.NONE);
        assertThat(stock.getMemoryPool().getMaxBytes()).isEqualTo(totalPool);

        // Explicit 0B stays disabled even with V2 and spill paths enabled
        NodeMemoryConfig disabledConfig = new NodeMemoryConfig()
                .setHeapHeadroom("200MB")
                .setMaxQueryMemoryPerNode("400MB")
                .setMaintenanceHeadroom(DataSize.ofBytes(0));
        LocalMemoryManager disabled = new LocalMemoryManager(disabledConfig, new TaskManagerConfig().setV2ExecutionEnabled(true), spillPathsConfig(), new TieredSpillConfig(), available);
        assertThat(disabled.getMaintenanceHeadroom().maxBytes()).isEqualTo(0);
        assertThat(disabled.getMemoryPool().getMaxBytes()).isEqualTo(totalPool);

        // Headroom >= pool size rejected
        NodeMemoryConfig tooLarge = new NodeMemoryConfig()
                .setHeapHeadroom("200MB")
                .setMaxQueryMemoryPerNode("400MB")
                .setMaintenanceHeadroom(DataSize.ofBytes(totalPool));
        assertThatThrownBy(() -> new LocalMemoryManager(tooLarge, new TaskManagerConfig().setV2ExecutionEnabled(true), available))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Maintenance headroom");

        // Explicit headroom leaving pool < query.max-memory-per-node rejected
        NodeMemoryConfig crowdsMaxQuery = new NodeMemoryConfig()
                .setHeapHeadroom("300MB")
                .setMaxQueryMemoryPerNode("650MB")
                .setMaintenanceHeadroom(DataSize.of(100, MEGABYTE));
        assertThatThrownBy(() -> new LocalMemoryManager(crowdsMaxQuery, new TaskManagerConfig().setV2ExecutionEnabled(true), DataSize.of(1, GIGABYTE).toBytes()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maintenance headroom");
    }

    @Test
    public void testHeadroomDoesNotDependOnLimitPerQuery()
    {
        long available = DataSize.of(1, GIGABYTE).toBytes();
        long totalPool = available - DataSize.of(300, MEGABYTE).toBytes();

        // A query that can use the whole pool still has to be able to spill
        for (long limit : ImmutableList.of(totalPool, totalPool - 1, totalPool / 2)) {
            NodeMemoryConfig config = new NodeMemoryConfig()
                    .setHeapHeadroom("300MB")
                    .setMaxQueryMemoryPerNode(limit + "B");
            LocalMemoryManager manager = new LocalMemoryManager(config, new TaskManagerConfig().setV2ExecutionEnabled(true), spillPathsConfig(), new TieredSpillConfig(), available);
            assertThat(manager.getMaintenanceHeadroom().maxBytes()).isEqualTo(totalPool / 10);
            assertThat(manager.getMemoryPool().getMaxBytes()).isEqualTo(totalPool - totalPool / 10);
        }
    }

    @Test
    public void testDefaultLimitDoesNotRestrictElasticPool()
    {
        // The default limit is 30% of the heap of this JVM, which is more than this node has
        NodeMemoryConfig config = new NodeMemoryConfig().setHeapHeadroom("1MB");
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig().setV2ExecutionEnabled(true);
        assertThatThrownBy(() -> new LocalMemoryManager(config, taskManagerConfig, DataSize.of(4, MEGABYTE).toBytes()))
                .hasMessageStartingWith("Invalid memory configuration");

        config.setV2BudgetMode(ELASTIC);
        assertThat(new LocalMemoryManager(config, taskManagerConfig, DataSize.of(4, MEGABYTE).toBytes()).getMemoryPool().getMaxBytes())
                .isEqualTo(DataSize.of(3, MEGABYTE).toBytes());
    }

    private static FeaturesConfig spillPathsConfig()
    {
        return new FeaturesConfig().setSpillerSpillPaths(ImmutableList.of("/tmp/spill"));
    }
}
