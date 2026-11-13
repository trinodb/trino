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
package io.trino.blob.cache.alluxio;

import alluxio.client.file.CacheContext;
import alluxio.client.file.URIStatus;
import alluxio.client.file.cache.CacheManager;
import alluxio.client.file.cache.CacheManagerOptions;
import alluxio.client.file.cache.DefaultPageMetaStore;
import alluxio.client.file.cache.PageMetaStore;
import alluxio.client.file.cache.PageStore;
import alluxio.client.file.cache.evictor.CacheEvictor;
import alluxio.client.file.cache.store.PageStoreOptions;
import alluxio.client.file.cache.store.PageStoreType;
import alluxio.conf.AlluxioConfiguration;
import alluxio.wire.FileInfo;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.google.inject.Inject;
import io.airlift.units.DataSize;
import io.opentelemetry.api.trace.Tracer;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;
import io.trino.spi.disk.DiskSpaceManager;
import jakarta.annotation.PreDestroy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadExecutor;

public class AlluxioCache
{
    private static final HashFunction HASH = Hashing.murmur3_128();

    private final Tracer tracer;
    private final DataSize pageSize;
    private final CacheManager cacheManager;
    private final AlluxioConfiguration config;
    private final List<BudgetedPageStoreDir> directories;
    private final ExecutorService reclaimExecutor = newSingleThreadExecutor(daemonThreadsNamed("alluxio-cache-reclaim"));

    @Inject
    public AlluxioCache(Tracer tracer, AlluxioCacheConfig config, DiskSpaceManager diskSpaceManager)
            throws IOException
    {
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.config = AlluxioConfigurationFactory.create(requireNonNull(config, "config is null"));
        this.pageSize = config.getCachePageSize();
        requireNonNull(diskSpaceManager, "diskSpaceManager is null");

        CacheManagerOptions options = CacheManagerOptions.create(this.config);
        List<BudgetedPageStoreDir> directories = new ArrayList<>();
        try {
            for (PageStoreOptions pageStoreOptions : options.getPageStoreOptions()) {
                checkArgument(pageStoreOptions.getType() == PageStoreType.LOCAL, "Unsupported page store type: %s", pageStoreOptions.getType());
                directories.add(new BudgetedPageStoreDir(
                        pageStoreOptions,
                        PageStore.create(pageStoreOptions),
                        CacheEvictor.create(options.getCacheEvictorOptions()),
                        diskSpaceManager,
                        reclaimExecutor));
            }
            this.directories = ImmutableList.copyOf(directories);
            PageMetaStore metaStore = new DefaultPageMetaStore(ImmutableList.copyOf(directories));
            this.cacheManager = CacheManager.Factory.create(this.config, options, metaStore);
            directories.forEach(directory -> directory.bind(metaStore, cacheManager));
        }
        catch (Throwable e) {
            closeAllSuppress(e, accounts(directories));
            reclaimExecutor.shutdownNow();
            throw e;
        }
    }

    private static AutoCloseable[] accounts(List<BudgetedPageStoreDir> directories)
    {
        return directories.stream()
                .map(directory -> (AutoCloseable) () -> directory.getAccount().close())
                .toArray(AutoCloseable[]::new);
    }

    public Optional<Blob> get(CacheKey key, BlobSource source, AlluxioCacheStats statistics)
            throws IOException
    {
        requireNonNull(key, "key is null");
        requireNonNull(source, "source is null");
        try {
            URIStatus status = uriStatus(cacheIdentifier(key), source);
            CacheManager tracingCacheManager = new TracingCacheManager(tracer, key.toString(), pageSize, cacheManager);
            return Optional.of(new AlluxioBlob(tracer, source, key.toString(), status, tracingCacheManager, config, statistics));
        }
        catch (Throwable e) {
            // The cache owns the source until a blob is returned, so it must not stay open
            // when this method fails
            closeAllSuppress(e, source);
            throwIfInstanceOf(e, IOException.class);
            throwIfUnchecked(e);
            throw new RuntimeException(e);
        }
    }

    /**
     * Hashes the key components with length framing, so distinct component lists can never
     * produce the same identifier regardless of the characters they contain.
     */
    @VisibleForTesting
    static String cacheIdentifier(CacheKey key)
    {
        Hasher hasher = HASH.newHasher();
        for (String component : key.components()) {
            hasher.putInt(component.length());
            hasher.putUnencodedChars(component);
        }
        return hasher.hash().toString();
    }

    // Invalidation is best effort per the BlobCache contract, and the alluxio page store cannot
    // deliver any of it: page ids are one-way hashes of the full cache key, so a key prefix
    // cannot be mapped back to its pages without an in-memory index over every cached blob,
    // which is unbounded (millions of entries) and would not survive restarts anyway. Stale
    // entries are dropped by TTL and size eviction only, so keys must be versioned (file length,
    // lastModified) when content can be overwritten in place.
    public void tryInvalidate(CacheKey prefix) {}

    @PreDestroy
    public void shutdown()
            throws Exception
    {
        reclaimExecutor.shutdownNow();
        cacheManager.close();
        for (BudgetedPageStoreDir directory : directories) {
            directory.getAccount().close();
        }
    }

    private static URIStatus uriStatus(String cacheIdentifier, BlobSource source)
            throws IOException
    {
        FileInfo info = new FileInfo()
                .setPath(source.toString())
                .setLength(source.length());
        return new URIStatus(info, CacheContext.defaults().setCacheIdentifier(cacheIdentifier));
    }
}
