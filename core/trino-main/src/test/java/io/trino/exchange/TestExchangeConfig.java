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
package io.trino.exchange;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static java.util.concurrent.TimeUnit.HOURS;

final class TestExchangeConfig
{
    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(ExchangeManagerConfig.class)
                .setExchangeManagerConfigFile(null)
                .setRemoveOrphanFilesEnabled(false)
                .setRemoveOrphanFilesInterval(new Duration(4, HOURS))
                .setRemoveOrphanFilesMinRetention(new Duration(12, HOURS)));
    }

    @Test
    void testExplicitPropertyMappings()
            throws IOException
    {
        Path exchangeConfig = Files.createTempFile(null, null);

        Map<String, String> properties = ImmutableMap.of(
                "exchange-manager.config-file", exchangeConfig.toString(),
                "exchange-manager.remove-orphan-files.enabled", "true",
                "exchange-manager.remove-orphan-files.interval", "2h",
                "exchange-manager.remove-orphan-files.min-retention", "1h");

        ExchangeManagerConfig expected = new ExchangeManagerConfig()
                .setExchangeManagerConfigFile(exchangeConfig.toFile())
                .setRemoveOrphanFilesEnabled(true)
                .setRemoveOrphanFilesInterval(new Duration(2, HOURS))
                .setRemoveOrphanFilesMinRetention(new Duration(1, HOURS));

        assertFullMapping(properties, expected);
    }
}
