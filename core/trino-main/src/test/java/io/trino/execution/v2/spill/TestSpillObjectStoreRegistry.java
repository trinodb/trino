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
package io.trino.execution.v2.spill;

import com.google.common.collect.ImmutableMap;
import com.google.inject.ConfigurationException;
import io.airlift.configuration.secrets.SecretsResolver;
import io.trino.spi.spill.SpillObjectStore;
import io.trino.spi.spill.SpillObjectStoreContext;
import io.trino.spi.spill.SpillObjectStoreFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static io.airlift.tracing.Tracing.noopTracer;
import static io.opentelemetry.api.OpenTelemetry.noop;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestSpillObjectStoreRegistry
{
    @Test
    void testMissingConfigurationFile()
    {
        assertThatThrownBy(() -> registry(true).loadSpillObjectStore())
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("Tiered spill is enabled, but spill storage configuration file does not exist: etc/spill-storage.properties");

        // The file is not needed while tiered spill is off.
        registry(false).loadSpillObjectStore();
    }

    @Test
    void testLoadsStoreByName(@TempDir Path directory)
            throws IOException
    {
        SpillObjectStoreRegistry registry = registry(true);
        SpillObjectStore store = new TestingSpillObjectStore(0);
        Map<String, String> storeConfig = new HashMap<>();
        registry.addSpillObjectStoreFactory(new SpillObjectStoreFactory()
        {
            @Override
            public String getName()
            {
                return "testing";
            }

            @Override
            public SpillObjectStore create(Map<String, String> config, SpillObjectStoreContext context)
            {
                storeConfig.putAll(config);
                return store;
            }
        });
        assertThatThrownBy(() -> registry.loadSpillObjectStore("unknown", ImmutableMap.of()))
                .hasMessage("Spill object store factory 'unknown' is not registered. Available factories: [testing]");
        assertThatThrownBy(registry::getSpillObjectStore)
                .hasMessage("Spill object store is not loaded");

        Path configFile = directory.resolve("spill-storage.properties");
        Files.writeString(configFile, "spill-storage.name=testing\ntesting.location=here");
        registry.loadSpillObjectStore(configFile.toFile());
        assertThat(registry.getSpillObjectStore()).isSameAs(store);
        assertThat(storeConfig).isEqualTo(ImmutableMap.of("testing.location", "here"));
    }

    private static SpillObjectStoreRegistry registry(boolean enabled)
    {
        return new SpillObjectStoreRegistry(new TieredSpillConfig().setEnabled(enabled), noop(), noopTracer(), new SecretsResolver(ImmutableMap.of()));
    }
}
