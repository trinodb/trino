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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Tracer;
import io.trino.blob.cache.local.PageFile.BlobMetadata;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.disk.DiskSpaceManager;
import jakarta.annotation.PreDestroy;
import org.weakref.jmx.Flatten;
import org.weakref.jmx.Managed;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.toIntExact;
import static java.lang.Math.unsignedMultiplyHigh;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Caches pages of blobs in files on local disks. All catalogs of the node share one instance.
 */
public final class LocalBlobCache
{
    private static final Logger log = Logger.get(LocalBlobCache.class);

    // Must be a power of two, as slots are selected with a mask
    @VisibleForTesting
    static final int LENGTH_SLOTS = 16_384;

    private final Tracer tracer;
    private final int pageSize;
    private final boolean cachingEnabled;
    private final PageProtection protection;
    private final DiskStats diskStats = new DiskStats();
    private final List<CacheDirectory> directories;
    private final long maxBytes;
    private final Set<Path> undeletedSaltFiles = ConcurrentHashMap.newKeySet();

    // Reads that skip page zero and end in the last page may leave no page zero to carry the length, so
    // it is kept in this direct-mapped table. A lookup compares the full page id, while a
    // publication replaces whatever holds the slot.
    private final AtomicReferenceArray<RememberedLength> lengths = new AtomicReferenceArray<>(LENGTH_SLOTS);

    // Invalidations of each slot, including those that found it empty or holding another blob. An
    // open captures the count before looking up the length, and may only publish the length while
    // the count is unchanged. Written while synchronized on lengths.
    private final AtomicLongArray invalidationCounts = new AtomicLongArray(LENGTH_SLOTS);

    @Inject
    public LocalBlobCache(Tracer tracer, LocalBlobCacheConfig config, DiskSpaceManager diskSpaceManager)
            throws IOException
    {
        this(tracer, config, diskSpaceManager, Ticker.systemTicker());
    }

    /**
     * @param ticker times how fast the cache grows back after it gave space to spill
     */
    @VisibleForTesting
    LocalBlobCache(Tracer tracer, LocalBlobCacheConfig config, DiskSpaceManager diskSpaceManager, Ticker ticker)
            throws IOException
    {
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.pageSize = toIntExact(config.getCachePageSize().toBytes());
        this.cachingEnabled = config.getCacheTtl().toMillis() > 0;
        this.protection = switch (config.getPageProtection()) {
            case NONE -> new PositionProtection();
            case CHECKSUM -> new ChecksumProtection();
            case ENCRYPTED -> config.getEncryptionKey()
                    .map(EncryptionProtection::new)
                    .orElseGet(EncryptionProtection::withRandomKey);
        };
        List<Long> maxSizes = maxSizes(config);
        this.directories = openDirectories(config.getCacheDirectories(), maxSizes, pageSize, config.getCacheTtl(), protection, diskStats, diskSpaceManager, ticker);
        this.maxBytes = directories.stream().mapToLong(CacheDirectory::maxBytes).sum();
    }

    private static List<Long> maxSizes(LocalBlobCacheConfig config)
            throws IOException
    {
        List<String> directories = config.getCacheDirectories();
        List<DataSize> maxSizes = config.getMaxCacheSizes();
        List<Integer> maxPercentages = config.getMaxCacheDiskUsagePercentages();
        if (!maxSizes.isEmpty()) {
            return maxSizes.stream()
                    .map(DataSize::toBytes)
                    .collect(toImmutableList());
        }
        ImmutableList.Builder<Long> sizes = ImmutableList.builder();
        for (int i = 0; i < directories.size(); i++) {
            Path directory = Files.createDirectories(Path.of(directories.get(i)));
            sizes.add(Math.round(maxPercentages.get(i) / 100.0 * Files.getFileStore(directory).getTotalSpace()));
        }
        return sizes.build();
    }

    private static List<CacheDirectory> openDirectories(List<String> paths, List<Long> maxSizes, int pageSize, Duration ttl, PageProtection protection, DiskStats stats, DiskSpaceManager diskSpaceManager, Ticker ticker)
            throws IOException
    {
        List<CacheDirectory> directories = new ArrayList<>();
        try {
            for (int i = 0; i < paths.size(); i++) {
                directories.add(new CacheDirectory(Path.of(paths.get(i)), maxSizes.get(i), pageSize, ttl, protection, stats, diskSpaceManager, ticker));
            }
        }
        catch (Throwable e) {
            closeAllSuppress(e, directories.toArray(CacheDirectory[]::new));
            throw e;
        }
        return ImmutableList.copyOf(directories);
    }

    public Optional<Blob> get(CacheKey key, BlobSource source, CatalogSalt catalogSalt, LocalBlobCacheStats statistics)
            throws IOException
    {
        requireNonNull(key, "key is null");
        requireNonNull(source, "source is null");
        if (!cachingEnabled) {
            source.close();
            return Optional.empty();
        }
        try {
            PageId firstPage = PageId.firstPage(key, catalogSalt.value(), pageSize);
            // Captured first, so an invalidation during the length lookup prevents publishing the length
            long invalidationCountAtOpen = invalidationCounts.get(lengthSlot(firstPage));
            BlobMetadata metadata = blobMetadata(firstPage, source);
            return Optional.of(new LocalBlob(tracer, this, key, firstPage, source, metadata, invalidationCountAtOpen, statistics));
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

    private BlobMetadata blobMetadata(PageId firstPage, BlobSource source)
            throws IOException
    {
        boolean canRememberLength = source.canRememberLength();
        if (canRememberLength) {
            CacheDirectory directory = directory(firstPage);
            RememberedLength entry = lengths.get(lengthSlot(firstPage));
            if (entry != null && entry.firstPage().equals(firstPage) && directory.canReuseLength(entry.metadata())) {
                return entry.metadata();
            }
            Optional<BlobMetadata> remembered = directory.rememberedLength(firstPage);
            if (remembered.isPresent()) {
                return remembered.orElseThrow();
            }
        }
        // Some readers rely on asking storage on every open to detect deletion, even on a cache hit.
        // Delta Lake uses this to find the end of its transaction log.
        return new BlobMetadata(source.length(), MILLISECONDS.toSeconds(System.currentTimeMillis()), canRememberLength);
    }

    void rememberLength(PageId firstPage, BlobMetadata metadata, long invalidationCountAtOpen)
    {
        int slot = lengthSlot(firstPage);
        RememberedLength entry = lengths.get(slot);
        // Identity means the length was published by this blob, or the blob was opened from this entry.
        // A colliding blob can have equal metadata.
        if (entry != null && entry.metadata() == metadata) {
            return;
        }
        synchronized (lengths) {
            if (invalidationCountAtOpen == invalidationCounts.get(slot) && directory(firstPage).canReuseLength(metadata)) {
                // Keeps an entry that another blob published after the read above, which is not synchronized
                lengths.compareAndSet(slot, entry, new RememberedLength(firstPage, metadata));
            }
        }
    }

    private void invalidateLength(PageId firstPage)
    {
        int slot = lengthSlot(firstPage);
        synchronized (lengths) {
            // The slot must be cleared before the count changes. Otherwise, a concurrent open could see the
            // new count with the old entry, and publish the invalidated length again.
            RememberedLength entry = lengths.get(slot);
            if (entry != null && entry.firstPage().equals(firstPage)) {
                lengths.set(slot, null);
            }
            invalidationCounts.incrementAndGet(slot);
        }
    }

    @VisibleForTesting
    static int lengthSlot(PageId firstPage)
    {
        return (int) firstPage.hash() & (LENGTH_SLOTS - 1);
    }

    /**
     * Invalidates a blob's remembered length for a full key, and its pages if page zero is cached.
     * A catalog name alone invalidates the whole catalog. Page names are one-way hashes of the full
     * key, so pages can not be found by any other prefix. The pages age out through eviction.
     */
    public void tryInvalidate(CacheKey prefix, CatalogSalt catalogSalt)
    {
        requireNonNull(prefix, "prefix is null");
        if (prefix.components().size() == 1) {
            catalogSalt.reset();
            return;
        }
        PageId firstPage = PageId.firstPage(prefix, catalogSalt.value(), pageSize);
        directory(firstPage).blobLength(firstPage).ifPresent(length -> {
            // The first page is deleted last, so an interrupted invalidation can be repeated
            for (long index = ceilDiv(length, pageSize) - 1; index >= 0; index--) {
                PageId page = firstPage.withIndex(index);
                directory(page).delete(page);
            }
        });
        invalidateLength(firstPage);
    }

    CatalogSalt catalogSalt(CatalogName catalog)
    {
        return new CatalogSalt(catalog, directories.stream()
                .map(CacheDirectory::catalogDirectory)
                .collect(toImmutableList()), protection, undeletedSaltFiles);
    }

    int pageSize()
    {
        return pageSize;
    }

    /**
     * Returns the directory storing the given page. Pages are distributed in proportion to the
     * maximum size of the directories.
     */
    CacheDirectory directory(PageId page)
    {
        // Mixed again, as the hash also selects the shard within the directory
        long position = unsignedMultiplyHigh(PageId.mix(page.hash()), maxBytes);
        for (CacheDirectory directory : directories) {
            position -= directory.maxBytes();
            if (position < 0) {
                return directory;
            }
        }
        throw new IllegalStateException("No directory for page " + page);
    }

    /**
     * Disk space used by the cache, with files rounded up to the space the limit accounts for them.
     */
    @Managed
    public long getCachedBytes()
    {
        return directories.stream().mapToLong(CacheDirectory::usedBytes).sum();
    }

    @Managed
    public long getMaxCachedBytes()
    {
        return maxBytes;
    }

    /**
     * Disk space the cache may use now. It is less than the maximum while spill uses the disk, and grows back slowly afterwards.
     */
    @Managed
    public long getAllowedCachedBytes()
    {
        return directories.stream().mapToLong(CacheDirectory::limitBytes).sum();
    }

    /**
     * Whether the pages from before the last restart have been accounted for. Until then they are
     * served, but new pages may not be written.
     */
    @Managed
    public boolean isInitialized()
    {
        return directories.stream().allMatch(CacheDirectory::isInitialized);
    }

    @Managed
    @Flatten
    public DiskStats getDiskStats()
    {
        return diskStats;
    }

    @VisibleForTesting
    Path path(PageId page)
    {
        return directory(page).path(page);
    }

    @PreDestroy
    public void shutdown()
    {
        for (CacheDirectory directory : directories) {
            try {
                directory.close();
            }
            catch (IOException e) {
                log.warn(e, "Failed to close cache directory");
            }
        }
    }

    private record RememberedLength(PageId firstPage, BlobMetadata metadata) {}
}
