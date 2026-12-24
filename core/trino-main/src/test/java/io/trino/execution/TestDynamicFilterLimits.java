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
package io.trino.execution;

import io.airlift.units.DataSize;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class TestDynamicFilterLimits
{
    @Test
    public void testLimits()
    {
        DynamicFilterConfig config = new DynamicFilterConfig()
                .setMaxDistinctValuesPerDriver(1)
                .setMaxSizePerDriver(DataSize.ofBytes(2))
                .setRangeRowLimitPerDriver(3)
                .setMaxSizePerOperator(DataSize.ofBytes(4))
                .setPartitionedMaxDistinctValuesPerDriver(5)
                .setPartitionedMaxSizePerDriver(DataSize.ofBytes(6))
                .setPartitionedRangeRowLimitPerDriver(7)
                .setPartitionedMaxSizePerOperator(DataSize.ofBytes(8));
        assertThat(DynamicFilterLimits.create(config, false)).isEqualTo(new DynamicFilterLimits(1, DataSize.ofBytes(2), 3, DataSize.ofBytes(4)));
        assertThat(DynamicFilterLimits.create(config, true)).isEqualTo(new DynamicFilterLimits(5, DataSize.ofBytes(6), 7, DataSize.ofBytes(8)));
        // A single build driver gets the per-driver limits of the whole task, within the same operator limit
        assertThat(DynamicFilterLimits.create(config, true).forSingleDriver(4)).isEqualTo(new DynamicFilterLimits(20, DataSize.ofBytes(24), 28, DataSize.ofBytes(8)));
        // A combined limit too large for an int is capped instead of wrapping to a negative limit
        assertThat(new DynamicFilterLimits(1, DataSize.ofBytes(2), 100_000_000, DataSize.ofBytes(4)).forSingleDriver(32))
                .isEqualTo(new DynamicFilterLimits(32, DataSize.ofBytes(64), Integer.MAX_VALUE, DataSize.ofBytes(4)));
    }
}
