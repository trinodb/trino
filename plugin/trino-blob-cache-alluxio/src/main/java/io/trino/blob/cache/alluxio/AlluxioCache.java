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
import alluxio.client.file.cache.store.PageStoreDir;
import alluxio.client.file.cache.store.PageStoreOptions;
import alluxio.conf.AlluxioConfiguration;
import alluxio.wire.FileInfo;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.google.inject.Inject;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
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

import static alluxio.client.file.cache.store.PageStoreType.LOCAL;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;

public class AlluxioCache
{
    private static final HashFunction HASH = Hashing.murmur3_128();

    private static final long RECLAIM_SHUTDOWN_TIMEOUT_SECONDS = 10;

    private final Tracer tracer;
    private final DataSize pageSize;
    private final PageMetaStore metaStore;
    private final CacheManager cacheManager;
    private final AlluxioConfiguration config;
    // Remembered lengths of sources that allow it, or empty for a zero TTL
    private final Optional<LengthCache> lengths;
    private final List<BudgetedPageStoreDir> directories;
    private final ExecutorService reclaimExecutor = newSingleThreadExecutor(daemonThreadsNamed("alluxio-cache-reclaim"));

    @Inject
    public AlluxioCache(Tracer tracer, AlluxioCacheConfig config, DiskSpaceManager diskSpaceManager)
            throws IOException
    {
        requireNonNull(diskSpaceManager, "diskSpaceManager is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.config = AlluxioConfigurationFactory.create(requireNonNull(config, "config is null"));
        this.pageSize = config.getCachePageSize();
        Optional<Duration> ttl = config.getCacheTTL();
        if (ttl.isPresent() && ttl.orElseThrow().toMillis() == 0) {
            this.lengths = Optional.empty();
        }
        else {
            this.lengths = Optional.of(new LengthCache(LengthCache.DEFAULT_MAX_SIZE, ttl, Ticker.systemTicker()));
        }

        CacheManagerOptions options = CacheManagerOptions.create(this.config);
        List<BudgetedPageStoreDir> pageStoreDirectories = new ArrayList<>();
        try {
            for (PageStoreOptions pageStoreOptions : options.getPageStoreOptions()) {
                checkArgument(pageStoreOptions.getType() == LOCAL, "Unsupported page store type: %s", pageStoreOptions.getType());
                pageStoreDirectories.add(new BudgetedPageStoreDir(
                        pageStoreOptions,
                        PageStore.create(pageStoreOptions),
                        CacheEvictor.create(options.getCacheEvictorOptions()),
                        diskSpaceManager,
                        reclaimExecutor));
            }
            this.directories = ImmutableList.copyOf(pageStoreDirectories);
            this.metaStore = new DefaultPageMetaStore(ImmutableList.copyOf(pageStoreDirectories));
            this.cacheManager = CacheManager.Factory.create(this.config, options, metaStore);
            for (BudgetedPageStoreDir directory : pageStoreDirectories) {
                directory.bind(metaStore, cacheManager);
            }
        }
        catch (Throwable e) {
            closeAllSuppress(e, accounts(pageStoreDirectories));
            // queued reclaims still run and complete their futures
            reclaimExecutor.shutdown();
            throw e;
        }
    }

    private static AutoCloseable[] accounts(List<BudgetedPageStoreDir> directories)
    {
        return directories.stream()
                .map(BudgetedPageStoreDir::account)
                .toArray(AutoCloseable[]::new);
    }

    public Optional<Blob> get(CacheKey key, BlobSource source, AlluxioCacheStats statistics)
            throws IOException
    {
        requireNonNull(key, "key is null");
        requireNonNull(source, "source is null");
        try {
            String cacheIdentifier = cacheIdentifier(key);
            URIStatus status = uriStatus(cacheIdentifier, source, length(key, source));
            // the directory Alluxio puts the pages of this blob in
            PageStoreDir cacheDirectory = metaStore.allocate(cacheIdentifier, status.getLength());
            CacheManager tracingCacheManager = new TracingCacheManager(tracer, key.toString(), pageSize, cacheManager);
            return Optional.of(new AlluxioBlob(tracer, source, key.toString(), status, tracingCacheManager, cacheDirectory, config, statistics));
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
    // pages are dropped by TTL and size eviction only, so keys must be versioned (file length,
    // lastModified) when content can be overwritten in place. Remembered lengths are invalidated.
    public void tryInvalidate(CacheKey prefix)
    {
        requireNonNull(prefix, "prefix is null");
        lengths.ifPresent(cache -> cache.invalidate(prefix));
    }

    @PreDestroy
    public void shutdown()
            throws Exception
    {
        // queued reclaims still run and complete their futures
        reclaimExecutor.shutdown();
        try {
            // a running reclaim stops at its next page
            reclaimExecutor.awaitTermination(RECLAIM_SHUTDOWN_TIMEOUT_SECONDS, SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        cacheManager.close();
        for (BudgetedPageStoreDir directory : directories) {
            directory.account().close();
        }
    }

    // A lookup needs the length even when every page is cached. Only a source that lets its
    // length be remembered is spared the request; any other is asked on every lookup, which
    // also fails the lookup once its file is deleted.
    // TODO: let a source expose a length it already knows, so such lookups skip the length cache and leave its room to files that need it
    private long length(CacheKey key, BlobSource source)
            throws IOException
    {
        if (source.canRememberLength() && lengths.isPresent()) {
            return lengths.orElseThrow().length(key, source);
        }
        return source.length();
    }

    private static URIStatus uriStatus(String cacheIdentifier, BlobSource source, long length)
    {
        FileInfo info = new FileInfo()
                .setPath(source.toString())
                .setLength(length);
        return new URIStatus(info, CacheContext.defaults().setCacheIdentifier(cacheIdentifier));
    }
}
