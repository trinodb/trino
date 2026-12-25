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

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.ConfigurationException;
import com.google.inject.Inject;
import com.google.inject.spi.Message;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.log.Logger;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Tracer;
import io.trino.spi.classloader.ThreadContextClassLoader;
import io.trino.spi.spill.SpillObjectStore;
import io.trino.spi.spill.SpillObjectStoreContext;
import io.trino.spi.spill.SpillObjectStoreFactory;
import jakarta.annotation.PreDestroy;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Strings.isNullOrEmpty;
import static io.airlift.configuration.ConfigurationLoader.loadPropertiesFrom;
import static java.util.Objects.requireNonNull;

public class SpillObjectStoreRegistry
{
    private static final Logger log = Logger.get(SpillObjectStoreRegistry.class);

    private static final File CONFIG_FILE = new File("etc/spill-storage.properties");
    private static final String SPILL_STORAGE_NAME_PROPERTY = "spill-storage.name";

    private final boolean enabled;
    private final OpenTelemetry openTelemetry;
    private final Tracer tracer;
    private final SecretsResolver secretsResolver;
    private final Map<String, SpillObjectStoreFactory> factories = new ConcurrentHashMap<>();
    private volatile SpillObjectStore store;

    @Inject
    public SpillObjectStoreRegistry(TieredSpillConfig config, OpenTelemetry openTelemetry, Tracer tracer, SecretsResolver secretsResolver)
    {
        this.enabled = config.isEnabled();
        this.openTelemetry = requireNonNull(openTelemetry, "openTelemetry is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.secretsResolver = requireNonNull(secretsResolver, "secretsResolver is null");
    }

    public void addSpillObjectStoreFactory(SpillObjectStoreFactory factory)
    {
        requireNonNull(factory, "factory is null");
        if (factories.putIfAbsent(factory.getName(), factory) != null) {
            throw new IllegalArgumentException("Spill object store factory '%s' is already registered".formatted(factory.getName()));
        }
    }

    public void loadSpillObjectStore()
    {
        if (enabled) {
            loadSpillObjectStore(CONFIG_FILE);
        }
    }

    @VisibleForTesting
    void loadSpillObjectStore(File configFile)
    {
        if (!configFile.exists()) {
            throw new ConfigurationException(List.of(new Message("Tiered spill is enabled, but spill storage configuration file does not exist: " + configFile)));
        }

        Map<String, String> properties = loadProperties(configFile);
        String name = properties.remove(SPILL_STORAGE_NAME_PROPERTY);
        checkArgument(!isNullOrEmpty(name), "Spill storage configuration %s does not contain %s", configFile, SPILL_STORAGE_NAME_PROPERTY);
        loadSpillObjectStore(name, properties);
    }

    public synchronized void loadSpillObjectStore(String name, Map<String, String> properties)
    {
        log.info("-- Loading spill object store %s --", name);

        checkState(store == null, "Spill object store is already loaded");

        SpillObjectStoreFactory factory = factories.get(name);
        checkArgument(factory != null, "Spill object store factory '%s' is not registered. Available factories: %s", name, factories.keySet());

        SpillObjectStoreContext context = new SpillObjectStoreContext()
        {
            @Override
            public OpenTelemetry getOpenTelemetry()
            {
                return openTelemetry;
            }

            @Override
            public Tracer getTracer()
            {
                return tracer;
            }
        };
        try (ThreadContextClassLoader _ = new ThreadContextClassLoader(factory.getClass().getClassLoader())) {
            store = factory.create(secretsResolver.getResolvedConfiguration(properties), context);
        }

        log.info("-- Loaded spill object store %s --", name);
    }

    public SpillObjectStore getSpillObjectStore()
    {
        SpillObjectStore store = this.store;
        checkState(store != null, "Spill object store is not loaded");
        return store;
    }

    @PreDestroy
    public void shutdown()
    {
        SpillObjectStore store = this.store;
        try {
            if (store != null) {
                store.shutdown();
            }
        }
        catch (Throwable t) {
            log.error(t, "Error shutting down spill object store");
        }
    }

    private static Map<String, String> loadProperties(File configFile)
    {
        try {
            return new HashMap<>(loadPropertiesFrom(configFile.getPath()));
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to read spill storage configuration file: " + configFile, e);
        }
    }
}
