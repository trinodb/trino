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

import com.google.inject.Injector;
import com.google.inject.Module;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.configuration.ConfigPropertyMetadata;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.hdfs.HdfsModule;
import io.trino.hdfs.authentication.HdfsAuthenticationModule;
import io.trino.plugin.base.ConnectorContextModule;
import io.trino.plugin.base.jmx.ConnectorObjectNameGeneratorModule;
import io.trino.plugin.base.jmx.MBeanServerModule;
import io.trino.spi.connector.ConnectorContext;
import org.weakref.jmx.guice.MBeanModule;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableMap.toImmutableMap;

public final class HdfsFileSystemManager
{
    private final Bootstrap bootstrap;
    private LifeCycleManager lifecycleManager;
    private ViewFsMountTable viewFsMountTable;

    public HdfsFileSystemManager(
            Map<String, String> config,
            String catalogName,
            ConnectorContext context)
    {
        List<Module> modules = new ArrayList<>();

        modules.add(new MBeanModule());
        modules.add(new MBeanServerModule());
        modules.add(new ConnectorObjectNameGeneratorModule("", ""));

        modules.add(new HdfsFileSystemModule());
        modules.add(new HdfsModule());
        modules.add(new HdfsAuthenticationModule());
        modules.add(new ConnectorContextModule(catalogName, context));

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

    public TrinoFileSystemFactory create()
    {
        checkState(lifecycleManager == null, "Already created");
        Injector injector = bootstrap.initialize();
        lifecycleManager = injector.getInstance(LifeCycleManager.class);
        viewFsMountTable = injector.getInstance(ViewFsMountTable.class);
        return injector.getInstance(HdfsFileSystemFactory.class);
    }

    public Function<Location, Optional<Entry<Location, Location>>> viewFsResolver()
    {
        checkState(viewFsMountTable != null, "Not created");
        return viewFsMountTable::resolve;
    }

    public void stop()
    {
        if (lifecycleManager != null) {
            lifecycleManager.stop();
        }
    }
}
