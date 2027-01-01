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
package io.trino.blob.cache.local;

import com.google.inject.Binder;
import com.google.inject.Injector;
import com.google.inject.Module;
import com.google.inject.Scopes;
import io.airlift.bootstrap.Bootstrap;
import io.opentelemetry.api.trace.Tracer;
import io.trino.plugin.base.jmx.MBeanServerModule;
import io.trino.spi.cache.BlobCacheManager;
import io.trino.spi.cache.BlobCacheManagerFactory;
import io.trino.spi.cache.CacheManagerContext;
import io.trino.spi.disk.DiskSpaceManager;
import org.weakref.jmx.guice.MBeanModule;

import java.util.Map;

import static io.airlift.configuration.ConfigBinder.configBinder;
import static org.weakref.jmx.guice.ExportBinder.newExporter;

public class LocalBlobCacheManagerFactory
        implements BlobCacheManagerFactory
{
    @Override
    public String getName()
    {
        return "local";
    }

    @Override
    public BlobCacheManager create(Map<String, String> config, CacheManagerContext context)
    {
        Module module = (Binder binder) -> {
            binder.bind(Tracer.class).toInstance(context.getTracer());
            binder.bind(DiskSpaceManager.class).toInstance(context.getDiskSpaceManager());
            configBinder(binder).bindConfig(LocalBlobCacheConfig.class);
            binder.bind(LocalBlobCache.class).in(Scopes.SINGLETON);
            binder.bind(LocalBlobCacheManager.class).in(Scopes.SINGLETON);
            // The cache is a single shared instance, so it exports under one generated name
            newExporter(binder).export(LocalBlobCache.class).withGeneratedName();
        };

        Bootstrap app = new Bootstrap(new MBeanModule(), new MBeanServerModule(), module)
                .doNotInitializeLogging()
                .disableSystemProperties()
                .setRequiredConfigurationProperties(config);

        Injector injector = app.initialize();
        return injector.getInstance(LocalBlobCacheManager.class);
    }
}
