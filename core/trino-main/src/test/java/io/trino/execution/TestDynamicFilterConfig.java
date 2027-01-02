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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxDataSize;
import io.airlift.units.MaxRatio;
import io.airlift.units.Ratio;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static com.google.common.math.DoubleMath.roundToLong;
import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.DynamicFilterConfig.DynamicFilterWaitPolicy.ADAPTIVE;
import static io.trino.execution.DynamicFilterConfig.DynamicFilterWaitPolicy.FIXED;
import static java.math.RoundingMode.DOWN;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class TestDynamicFilterConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(DynamicFilterConfig.class)
                .setEnableDynamicFiltering(true)
                .setEnableDynamicRowFiltering(true)
                .setDynamicRowFilterSelectivityThreshold(Ratio.of(0.7))
                .setMaxDistinctValuesPerDriver(50_000)
                .setMaxSizePerDriver(DataSize.of(4, MEGABYTE))
                .setRangeRowLimitPerDriver(100_000)
                .setMaxSizePerOperator(DataSize.of(5, MEGABYTE))
                .setPartitionedMaxDistinctValuesPerDriver(20_000)
                .setPartitionedMaxSizePerDriver(DataSize.of(200, KILOBYTE))
                .setPartitionedRangeRowLimitPerDriver(30_000)
                .setPartitionedMaxSizePerOperator(DataSize.of(5, MEGABYTE))
                .setMaxSizePerFilter(DataSize.of(10, MEGABYTE))
                .setWaitPolicy(FIXED)
                .setMaxWait(new Duration(60, SECONDS))
                .setBlockingMaxWait(new Duration(10, SECONDS))
                .setBloomFilterEnabled(false)
                .setBloomFilterMaxSize(DataSize.of(16, MEGABYTE))
                .setBloomFilterWaitTimeout(new Duration(0, SECONDS))
                .setBloomFilterMaxTotalSizePerQuery(DataSize.of(64, MEGABYTE))
                // HeapSizeParser rounds relative sizes down
                .setBloomFilterMaxTotalSizePerCoordinator(DataSize.ofBytes(roundToLong(Runtime.getRuntime().maxMemory() * 5.0 / 100, DOWN)).toString()));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("enable-dynamic-filtering", "false")
                .put("enable-dynamic-row-filtering", "false")
                .put("dynamic-row-filtering.selectivity-threshold", "0.8")
                .put("dynamic-filtering.max-distinct-values-per-driver", "256")
                .put("dynamic-filtering.max-size-per-driver", "64kB")
                .put("dynamic-filtering.range-row-limit-per-driver", "200000")
                .put("dynamic-filtering.max-size-per-operator", "642kB")
                .put("dynamic-filtering.partitioned.max-distinct-values-per-driver", "256")
                .put("dynamic-filtering.partitioned.max-size-per-driver", "64kB")
                .put("dynamic-filtering.partitioned.range-row-limit-per-driver", "200000")
                .put("dynamic-filtering.partitioned.max-size-per-operator", "643kB")
                .put("dynamic-filtering.max-size-per-filter", "3411kB")
                .put("dynamic-filtering.wait-policy", "ADAPTIVE")
                .put("dynamic-filtering.max-wait", "2m")
                .put("dynamic-filtering.blocking-max-wait", "5s")
                .put("dynamic-filtering.bloom-filter.enabled", "true")
                .put("dynamic-filtering.bloom-filter.max-size", "4MB")
                .put("dynamic-filtering.bloom-filter.wait-timeout", "5s")
                .put("dynamic-filtering.bloom-filter.max-total-size-per-query", "32MB")
                .put("dynamic-filtering.bloom-filter.max-total-size-per-coordinator", "10%")
                .buildOrThrow();

        DynamicFilterConfig expected = new DynamicFilterConfig()
                .setEnableDynamicFiltering(false)
                .setEnableDynamicRowFiltering(false)
                .setDynamicRowFilterSelectivityThreshold(Ratio.of(0.8))
                .setMaxDistinctValuesPerDriver(256)
                .setMaxSizePerDriver(DataSize.of(64, KILOBYTE))
                .setRangeRowLimitPerDriver(200000)
                .setMaxSizePerOperator(DataSize.of(642, KILOBYTE))
                .setPartitionedMaxDistinctValuesPerDriver(256)
                .setPartitionedMaxSizePerDriver(DataSize.of(64, KILOBYTE))
                .setPartitionedRangeRowLimitPerDriver(200000)
                .setPartitionedMaxSizePerOperator(DataSize.of(643, KILOBYTE))
                .setMaxSizePerFilter(DataSize.of(3411, KILOBYTE))
                .setWaitPolicy(ADAPTIVE)
                .setMaxWait(new Duration(2, MINUTES))
                .setBlockingMaxWait(new Duration(5, SECONDS))
                .setBloomFilterEnabled(true)
                .setBloomFilterMaxSize(DataSize.of(4, MEGABYTE))
                .setBloomFilterWaitTimeout(new Duration(5, SECONDS))
                .setBloomFilterMaxTotalSizePerQuery(DataSize.of(32, MEGABYTE))
                .setBloomFilterMaxTotalSizePerCoordinator("10%");

        assertFullMapping(properties, expected);
    }

    @Test
    public void testSelectivityThresholdValidation()
    {
        assertValidates(new DynamicFilterConfig().setDynamicRowFilterSelectivityThreshold(Ratio.ZERO));
        assertValidates(new DynamicFilterConfig().setDynamicRowFilterSelectivityThreshold(Ratio.ONE));
        assertFailsValidation(
                new DynamicFilterConfig().setDynamicRowFilterSelectivityThreshold(Ratio.of(1.1)),
                "dynamicRowFilterSelectivityThreshold",
                "must be less than or equal to 1",
                MaxRatio.class);
    }

    @Test
    public void testBloomFilterMaxSizeValidation()
    {
        // a filter larger than the exchange client reads could never reach a task
        assertValidates(new DynamicFilterConfig().setBloomFilterMaxSize(DataSize.of(63, MEGABYTE)));
        assertFailsValidation(
                new DynamicFilterConfig().setBloomFilterMaxSize(DataSize.of(64, MEGABYTE)),
                "bloomFilterMaxSize",
                "must be less than or equal to 63MB",
                MaxDataSize.class);
    }
}
