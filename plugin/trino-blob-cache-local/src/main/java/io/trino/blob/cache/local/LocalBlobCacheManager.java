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

import com.google.inject.Inject;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.log.Logger;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobCache;
import io.trino.spi.cache.BlobCacheManager;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheCapability;
import io.trino.spi.cache.CacheKey;
import io.trino.spi.catalog.CatalogName;
import org.weakref.jmx.MBeanExporter;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static io.trino.spi.cache.CacheCapability.CAN_EXCEED_HEAP_SIZE;
import static java.util.Objects.requireNonNull;
import static org.weakref.jmx.ObjectNames.generatedNameOf;

public class LocalBlobCacheManager
        implements BlobCacheManager
{
    private static final Logger log = Logger.get(LocalBlobCacheManager.class);

    private final LocalBlobCache sharedCache;
    private final MBeanExporter exporter;
    private final LifeCycleManager lifeCycleManager;
    private final Map<CatalogName, CatalogEntry> catalogs = new ConcurrentHashMap<>();

    @Inject
    public LocalBlobCacheManager(LocalBlobCache sharedCache, MBeanExporter exporter, LifeCycleManager lifeCycleManager)
    {
        this.sharedCache = requireNonNull(sharedCache, "sharedCache is null");
        this.exporter = requireNonNull(exporter, "exporter is null");
        this.lifeCycleManager = requireNonNull(lifeCycleManager, "lifeCycleManager is null");
    }

    @Override
    public boolean hasCapability(CacheCapability capability)
    {
        return capability == CAN_EXCEED_HEAP_SIZE;
    }

    @Override
    public BlobCache create(CatalogName catalog, Set<CacheCapability> capabilities)
    {
        requireNonNull(catalog, "catalog is null");
        return catalogs.computeIfAbsent(catalog, _ -> {
            LocalBlobCacheStats stats = new LocalBlobCacheStats();
            CatalogSalt salt = sharedCache.catalogSalt(catalog);
            // Load it here rather than on a query thread, which can be interrupted
            salt.value();
            String name = generatedNameOf(LocalBlobCacheStats.class, catalog.toString());
            CatalogEntry entry = new CatalogEntry(name, salt, new CatalogBlobCache(sharedCache, salt, stats));
            try {
                exporter.export(name, stats);
            }
            catch (Exception e) {
                log.warn(e, "Failed to register LocalBlobCacheStats MBean for catalog %s", catalog);
            }
            return entry;
        }).blobCache();
    }

    @Override
    public void drop(CatalogName catalog)
    {
        // Computed, so that a replacement created at the same time does not load the old salt
        catalogs.compute(catalog, (_, entry) -> {
            if (entry == null) {
                // The catalog may have cached data before a restart and not been used since
                sharedCache.catalogSalt(catalog).drop();
                return null;
            }
            unexport(catalog, entry);
            entry.salt().drop();
            return null;
        });
    }

    @Override
    public void shutdown()
    {
        // Closes the shared cache and unregisters all MBeans. The catalogs must not be dropped, as
        // their pages stay on disk for the next start.
        lifeCycleManager.stop();
    }

    private void unexport(CatalogName catalog, CatalogEntry entry)
    {
        try {
            exporter.unexport(entry.objectName());
        }
        catch (Exception e) {
            log.warn(e, "Failed to unregister LocalBlobCacheStats MBean for catalog %s", catalog);
        }
    }

    private record CatalogEntry(String objectName, CatalogSalt salt, BlobCache blobCache) {}

    // keys arrive with the catalog name as their first component, so catalogs can share the cache
    private record CatalogBlobCache(LocalBlobCache delegate, CatalogSalt salt, LocalBlobCacheStats stats)
            implements BlobCache
    {
        @Override
        public Optional<Blob> get(CacheKey key, BlobSource source)
                throws IOException
        {
            return delegate.get(key, source, salt, stats);
        }

        @Override
        public void tryInvalidate(CacheKey prefix)
        {
            delegate.tryInvalidate(prefix, salt);
        }
    }
}
