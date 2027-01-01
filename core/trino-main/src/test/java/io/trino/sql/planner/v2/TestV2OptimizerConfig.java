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
package io.trino.sql.planner.v2;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

class TestV2OptimizerConfig
{
    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(V2OptimizerConfig.class)
                .setEnabled(false)
                .setTimeout(new Duration(3, MINUTES))
                .setRemoveDerivedGroupingKeys(true)
                .setLimitAggregationInput(true)
                .setCorrelatedAggregationWindowsEnabled(true)
                .setTopNLateMaterializationEnabled(true)
                .setRowFilterSecurityBarrierEnabled(false));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("v2-optimizer.enabled", "true")
                .put("v2-optimizer.timeout", "10s")
                .put("v2-optimizer.remove-derived-grouping-keys", "false")
                .put("v2-optimizer.limit-aggregation-input", "false")
                .put("v2-optimizer.correlated-aggregation-windows.enabled", "false")
                .put("v2-optimizer.topn-late-materialization.enabled", "false")
                .put("v2-optimizer.row-filter-security-barrier-enabled", "true")
                .buildOrThrow();

        V2OptimizerConfig expected = new V2OptimizerConfig()
                .setEnabled(true)
                .setTimeout(new Duration(10, SECONDS))
                .setRemoveDerivedGroupingKeys(false)
                .setLimitAggregationInput(false)
                .setCorrelatedAggregationWindowsEnabled(false)
                .setTopNLateMaterializationEnabled(false)
                .setRowFilterSecurityBarrierEnabled(true);

        assertFullMapping(properties, expected);
    }
}
