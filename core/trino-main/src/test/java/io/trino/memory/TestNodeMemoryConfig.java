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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.memory.NodeMemoryConfig.V2BudgetMode;
import io.trino.memory.NodeMemoryConfig.V2PressureAction;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static com.google.common.math.DoubleMath.roundToLong;
import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static java.math.RoundingMode.DOWN;

public class TestNodeMemoryConfig
{
    private static final long AVAILABLE_HEAP_MEMORY = Runtime.getRuntime().maxMemory();

    @Test
    public void testDefaults()
    {
        // HeapSizeParser rounds relative sizes down, as rounding each to the nearest byte
        // could make percentages summing to 100% exceed the heap by one byte
        long defaultSize = roundToLong(AVAILABLE_HEAP_MEMORY * 3.0 / 10, DOWN);
        assertRecordedDefaults(recordDefaults(NodeMemoryConfig.class)
                .setMaxQueryMemoryPerNode(DataSize.ofBytes(defaultSize).toString())
                .setHeapHeadroom(DataSize.ofBytes(defaultSize).toString())
                .setDynamicSoftMaxHeapEnabled(false)
                .setMaintenanceHeadroom(null)
                .setV2BudgetMode(V2BudgetMode.FIXED)
                .setV2PressureAction(V2PressureAction.EVACUATE));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("query.max-memory-per-node", "1GB")
                .put("memory.heap-headroom-per-node", "1GB")
                .put("memory.dynamic-soft-max-heap.enabled", "true")
                .put("experimental.v2-maintenance-headroom", "128MB")
                .put("experimental.v2-budget-mode", "ELASTIC")
                .put("experimental.v2-pressure-action", "KILL")
                .buildOrThrow();

        NodeMemoryConfig expected = new NodeMemoryConfig()
                .setMaxQueryMemoryPerNode("1GB")
                .setHeapHeadroom("1GB")
                .setDynamicSoftMaxHeapEnabled(true)
                .setMaintenanceHeadroom(DataSize.of(128, DataSize.Unit.MEGABYTE))
                .setV2BudgetMode(V2BudgetMode.ELASTIC)
                .setV2PressureAction(V2PressureAction.KILL);

        assertFullMapping(properties, expected);
    }

    @Test
    public void testExplicitPropertyMappingsWithRelativeValues()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("query.max-memory-per-node", "50%")
                .put("memory.heap-headroom-per-node", "25%")
                .put("memory.dynamic-soft-max-heap.enabled", "true")
                .put("experimental.v2-maintenance-headroom", "64MB")
                .put("experimental.v2-budget-mode", "ELASTIC")
                .put("experimental.v2-pressure-action", "KILL")
                .buildOrThrow();

        NodeMemoryConfig expected = new NodeMemoryConfig()
                .setMaxQueryMemoryPerNode(DataSize.ofBytes(Math.round(AVAILABLE_HEAP_MEMORY * 0.5)).toString())
                .setHeapHeadroom(DataSize.ofBytes(Math.round(AVAILABLE_HEAP_MEMORY * 0.25)).toString())
                .setDynamicSoftMaxHeapEnabled(true)
                .setMaintenanceHeadroom(DataSize.of(64, DataSize.Unit.MEGABYTE))
                .setV2BudgetMode(V2BudgetMode.ELASTIC)
                .setV2PressureAction(V2PressureAction.KILL);

        assertFullMapping(properties, expected);
    }
}
