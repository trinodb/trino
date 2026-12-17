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
package io.trino.filesystem.hdfs;

import com.google.common.collect.ImmutableMap;
import com.google.inject.Injector;
import com.google.inject.Module;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.configuration.ConfigPropertyMetadata;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.hdfs.ConfigurationInitializer;
import io.trino.hdfs.HdfsConfigurationInitializer;
import io.trino.hdfs.HdfsModule;
import io.trino.hdfs.ViewFsConfigurationInitializer;
import io.trino.hdfs.authentication.HdfsAuthenticationModule;
import io.trino.plugin.base.ConnectorContextModule;
import io.trino.plugin.base.jmx.ConnectorObjectNameGeneratorModule;
import io.trino.plugin.base.jmx.MBeanServerModule;
import io.trino.spi.connector.ConnectorContext;
import org.apache.hadoop.conf.Configuration;
import org.weakref.jmx.guice.MBeanModule;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.inject.multibindings.Multibinder.newSetBinder;

public final class HdfsFileSystemManager
{
    private final ViewFsConfigurationInitializer viewFsConfigurationInitializer;
    private final Bootstrap bootstrap;
    private HdfsConfigurationInitializer hdfsConfigurationInitializer;
    private LifeCycleManager lifecycleManager;

    public HdfsFileSystemManager(
            Map<String, String> config,
            String catalogName,
            ConnectorContext context)
    {
        this.viewFsConfigurationInitializer = new ViewFsConfigurationInitializer();

        List<Module> modules = new ArrayList<>();

        modules.add(new MBeanModule());
        modules.add(new MBeanServerModule());
        modules.add(new ConnectorObjectNameGeneratorModule("", ""));

        modules.add(new HdfsFileSystemModule());
        modules.add(new HdfsModule());
        modules.add(new HdfsAuthenticationModule());
        modules.add(new ConnectorContextModule(catalogName, context));
        modules.add(binder -> newSetBinder(binder, ConfigurationInitializer.class).addBinding()
                .toInstance(viewFsConfigurationInitializer));

        bootstrap = new Bootstrap("io.trino.bootstrap.catalog." + catalogName, modules)
                .doNotInitializeLogging()
                .setRequiredConfigurationProperties(Map.of())
                .setOptionalConfigurationProperties(config);
    }

    public Map<String, Boolean> configure()
    {
        return bootstrap.configure()
                .stream()
                .collect(toImmutableMap(ConfigPropertyMetadata::name, ConfigPropertyMetadata::securitySensitive));
    }

    public Map<String, String> getViewFsProperties()
    {
        checkState(hdfsConfigurationInitializer != null, "Not created");
        Configuration configuration = hdfsConfigurationInitializer.getResourcesConfiguration();

        ImmutableMap.Builder<String, String> result = ImmutableMap.builder();
        for (Entry<String, String> entry : configuration) {
            String key = entry.getKey();
            if (isViewFsRelevantKey(key)) {
                String value = configuration.get(key);
                if (value != null) {
                    result.put(key, value);
                }
            }
        }
        return result.buildOrThrow();
    }

    public void setUnwrappedViewFsSchemes(Set<String> unwrappedViewFsSchemes)
    {
        viewFsConfigurationInitializer.setUnwrappedSchemes(unwrappedViewFsSchemes);
    }

    private static boolean isViewFsRelevantKey(String key)
    {
        return key.startsWith("fs.viewfs.")
                || (key.startsWith("fs.") && key.endsWith(".impl"))
                || key.equals("fs.defaultFS");
    }

    public TrinoFileSystemFactory create()
    {
        checkState(lifecycleManager == null, "Already created");
        Injector injector = bootstrap.initialize();
        lifecycleManager = injector.getInstance(LifeCycleManager.class);
        hdfsConfigurationInitializer = injector.getInstance(HdfsConfigurationInitializer.class);
        return injector.getInstance(HdfsFileSystemFactory.class);
    }

    public void stop()
    {
        if (lifecycleManager != null) {
            lifecycleManager.stop();
        }
    }
}
