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
package io.trino.plugin.clickhouse;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import jakarta.validation.constraints.AssertTrue;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class TestClickHouseConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(ClickHouseConfig.class)
                .setMapStringAsVarchar(false)
                .setClusterName(null)
                .setSocketTimeout(new Duration(10, MINUTES)));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("clickhouse.map-string-as-varchar", "true")
                .put("clickhouse.cluster-name", "test_cluster")
                .put("clickhouse.socket-timeout", "30s")
                .buildOrThrow();

        ClickHouseConfig expected = new ClickHouseConfig()
                .setMapStringAsVarchar(true)
                .setClusterName("test_cluster")
                .setSocketTimeout(new Duration(30, SECONDS));

        assertFullMapping(properties, expected);
    }

    @Test
    public void testClusterName()
    {
        assertFailsValidation(
                new ClickHouseConfig().setClusterName(" "),
                "clusterNameValid",
                "clickhouse.cluster-name must not be blank",
                AssertTrue.class);
    }
}
