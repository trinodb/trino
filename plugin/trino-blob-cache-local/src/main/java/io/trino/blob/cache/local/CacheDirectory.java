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
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.blob.cache.local.PageFile.BlobMetadata;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.ReclaimableDiskCache;

import java.io.Closeable;
import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Predicate;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.util.concurrent.Uninterruptibles.joinUninterruptibly;
import static io.airlift.units.DataSize.succinctBytes;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * The pages stored in one configured directory:
 * <pre>
 * v1/cache.lock          held while the directory is in use
 * v1/access.sketch       access counts, saved so that a restart does not forget which pages are popular
 * v1/catalogs/           identity of each catalog, see {@link CatalogSalt}
 * v1/tmp/                pages being written, emptied at startup
 * v1/data/000 .. fff/    one immutable file per page, see {@link PageFile}. Each of these shards is
 *                        created by its first write
 * </pre>
 * The files are the only index of the cache. A read opens the file its page would have, without
 * taking a lock, and any failure to do so is a miss.
 * <p>
 * A single thread sweeps the shards round-robin, for as long as the directory is open. Sweeping a
 * shard deletes its expired pages, corrects the accounting, and evicts the least popular pages
 * when the directory or its disk is nearly full. Reads and writes never wait for it: when it falls
 * behind, writes are declined.
 * <p>
 * The directory shares its disk with the other accounts of the {@link DiskSpaceManager}, so its limit
 * is the smaller of its maximum size and what the manager allows. The limit drops at once when spill
 * takes the space, and the sweeper then evicts down to it, except for a minimum that keeps the most
 * popular pages. It rises again slowly, so that the cache does not refill the disk between two spills.
 */
@ThreadSafe
final class CacheDirectory
        implements Closeable, ReclaimableDiskCache
{
    private static final Logger log = Logger.get(CacheDirectory.class);

    @VisibleForTesting
    static final int SHARD_COUNT = 4096;

    private static final String SKETCH_NAME = "access.sketch";
    private static final int DISK_BLOCK_SIZE = 4096;
    // Default space per inode of ext4, so the size limit also keeps small pages from using up the inodes
    private static final int MIN_PAGE_CHARGE = 16 * 1024;
    // Larger pages mostly hold files that are smaller than the page
    private static final int TYPICAL_PAGE_SIZE = 1024 * 1024;
    private static final int MIN_PAGES_PER_BATCH = 256;
    private static final long SWEEP_INTERVAL_NANOS = HOURS.toNanos(1);
    private static final long MAX_PAUSE_NANOS = MINUTES.toNanos(1);
    private static final long MIN_RETRY_DELAY_NANOS = SECONDS.toNanos(1);

    // Time in which the limit rises from zero to the maximum size
    @VisibleForTesting
    static final long REGROWTH_PERIOD_NANOS = MINUTES.toNanos(10);
    // Share of the maximum size that is not given back, so the most popular pages survive a large spill
    @VisibleForTesting
    static final double MIN_SHARE = 0.05;

    private static final Comparator<StoredPage> EVICTION_ORDER = Comparator.comparingInt(StoredPage::accesses)
            .thenComparingLong(StoredPage::writeTimeMillis);

    private final Path directory;
    private final int pageSize;
    private final long ttlMillis;
    private final PageProtection protection;
    private final DiskStats stats;

    private final long maxBytes;
    private final long minBytes;
    private final long maxPageCharge;
    private final Ticker ticker;
    private final DiskSpaceCacheAccount account;
    private final Object limitLock = new Object();
    // Fractional, because frequent reads would otherwise round every small rise down to nothing
    @GuardedBy("limitLock")
    private double currentLimit;
    @GuardedBy("limitLock")
    private long limitUpdateNanos;

    private final DirectoryLock lock;
    private final Path temporaryDirectory;
    private final Path catalogDirectory;
    private final Path sketchFile;
    private final List<Shard> shards;
    private final AccessSketch sketch;

    // Every page is charged to its shard and to the total. A write charges the total when it reserves
    // its space, and the shard only once the page is stored. The two are updated one after the other,
    // so a sweep can be off by a concurrent write or delete, which the next sweep corrects.
    private final AtomicLongArray shardBytes = new AtomicLongArray(SHARD_COUNT);
    private final AtomicLong usedBytes = new AtomicLong();

    private final Thread sweeper;
    private final int batchCount;
    private final int shardsPerBatch;
    // Set by a write that failed because the disk is full, although the cache is within its limit
    private volatile boolean diskFull;
    // The last request to give space back, until it is done
    private final AtomicReference<Reclaim> activeReclaim = new AtomicReference<>();
    // Only accessed by the sweeper
    private long evictionTarget;
    private long nextDiskFullLogTime = System.nanoTime();
    private int nextBatch;
    private int failedShards;
    private boolean failedShardsLogged;
    private boolean failedSaveLogged;
    private volatile int completedBatches;
    private volatile boolean closed;

    CacheDirectory(Path root, long maxBytes, int pageSize, Duration ttl, PageProtection protection, DiskStats stats, DiskSpaceManager diskSpaceManager, Ticker ticker)
            throws IOException
    {
        checkArgument(maxBytes > 0, "maxBytes is not positive");
        this.maxBytes = maxBytes;
        this.pageSize = pageSize;
        this.protection = requireNonNull(protection, "protection is null");
        this.minBytes = (long) (maxBytes * MIN_SHARE);
        this.maxPageCharge = charge(PageFile.fileSize(protection, pageSize));
        this.ttlMillis = ttl.toMillis();
        this.stats = requireNonNull(stats, "stats is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        requireNonNull(diskSpaceManager, "diskSpaceManager is null");

        // Independent of the version of the page files, which are counted and evicted regardless of it
        this.directory = root.resolve("v1");
        this.temporaryDirectory = directory.resolve("tmp");
        this.catalogDirectory = directory.resolve("catalogs");
        this.sketchFile = directory.resolve(SKETCH_NAME + protection.fileSuffix());
        Path dataDirectory = directory.resolve("data");
        Files.createDirectories(root);
        // Cached data is as confidential as the tables it is from
        Files.createDirectories(directory, ownerOnlyPermissions(directory));
        this.lock = DirectoryLock.acquire(directory);
        try {
            Files.createDirectories(catalogDirectory);
            Files.createDirectories(temporaryDirectory);
            deleteFiles(temporaryDirectory, _ -> true);
            // Of another protection or key. The sweeper deletes the pages.
            deleteFiles(catalogDirectory, name -> !isReadable(name));
            CatalogSalt.forceDirectory(catalogDirectory);
            deleteFiles(directory, name -> name.startsWith(SKETCH_NAME) && !name.equals(sketchFile.getFileName().toString()));
            verifyHardLinks();
            this.shards = loadShards(dataDirectory);
            this.sketch = AccessSketch.load(sketchFile, maxBytes / min(pageSize, TYPICAL_PAGE_SIZE));

            // Pages are evicted relative to others of the same batch, so a batch must hold enough of them
            long batches = clamp(lowWatermark(maxBytes) / ((long) MIN_PAGES_PER_BATCH * maxPageCharge), 1, SHARD_COUNT);
            this.batchCount = (int) Long.highestOneBit(batches);
            this.shardsPerBatch = SHARD_COUNT / batchCount;

            this.sweeper = Thread.ofPlatform()
                    .name("local-blob-cache-" + root)
                    .daemon()
                    .unstarted(this::sweep);
            // The manager reads the used bytes right away. Pages from before a restart count as the assumed size.
            this.account = diskSpaceManager.createCacheAccount("local-blob-cache", directory, maxBytes, this);
            try {
                synchronized (limitLock) {
                    currentLimit = min(maxBytes, account.getAllowedBytes());
                    limitUpdateNanos = ticker.read();
                }
                sweeper.start();
            }
            catch (Throwable e) {
                try (account) {
                    throw e;
                }
            }
        }
        catch (Throwable e) {
            try (lock) {
                throw e;
            }
        }
    }

    private static FileAttribute<?>[] ownerOnlyPermissions(Path directory)
    {
        if (!directory.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            return new FileAttribute<?>[0];
        }
        return new FileAttribute<?>[] {PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"))};
    }

    private static void deleteFiles(Path directory, Predicate<String> names)
            throws IOException
    {
        try (DirectoryStream<Path> files = Files.newDirectoryStream(directory)) {
            for (Path file : files) {
                if (names.test(file.getFileName().toString())) {
                    Files.delete(file);
                }
            }
        }
        catch (DirectoryIteratorException e) {
            throw e.getCause();
        }
    }

    private void verifyHardLinks()
            throws IOException
    {
        Path file = Files.createFile(temporaryFile());
        Path link = temporaryFile();
        try {
            Files.createLink(link, file);
        }
        catch (UnsupportedOperationException | IOException e) {
            throw new IOException("Cache directory is on a file system that does not support hard links: " + directory, e);
        }
        finally {
            Files.deleteIfExists(link);
            Files.deleteIfExists(file);
        }
    }

    /**
     * Finds the shards a previous run created. The others are created by their first write. The size
     * of the existing shards is not known until they are swept. Until then they are assumed to use up
     * the entire limit, so that writes can not exceed it.
     */
    private List<Shard> loadShards(Path dataDirectory)
            throws IOException
    {
        Files.createDirectories(dataDirectory);
        Set<String> existing = new HashSet<>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(dataDirectory)) {
            files.forEach(file -> existing.add(file.getFileName().toString()));
        }
        catch (DirectoryIteratorException e) {
            throw e.getCause();
        }
        List<Shard> shards = new ArrayList<>(SHARD_COUNT);
        int existingShards = 0;
        for (int i = 0; i < SHARD_COUNT; i++) {
            String name = "%03x".formatted(i);
            boolean created = existing.contains(name);
            if (created) {
                existingShards++;
            }
            shards.add(new Shard(dataDirectory.resolve(name), created));
        }
        for (int i = 0; i < SHARD_COUNT; i++) {
            if (shards.get(i).isCreated()) {
                long assumedBytes = maxBytes / existingShards + 1;
                shardBytes.set(i, assumedBytes);
                usedBytes.addAndGet(assumedBytes);
            }
        }
        return ImmutableList.copyOf(shards);
    }

    /**
     * Opens the file of a page, or returns empty when the page is not cached.
     */
    Optional<PageFile> open(PageId page, long blobLength)
            throws ClosedByInterruptException
    {
        try {
            return Optional.of(PageFile.open(protection, path(page), page, pageSize, blobLength));
        }
        catch (NoSuchFileException _) {
            return Optional.empty();
        }
        catch (IOException e) {
            recordFailedRead(page, e);
            return Optional.empty();
        }
    }

    /**
     * Reads a range of an open page. Returns false when the page has expired, in which case it is deleted.
     */
    boolean read(PageFile file, int position, byte[] buffer, int offset, int length)
            throws IOException
    {
        long timestampSeconds = file.read(position, buffer, offset, length);
        if (isExpired(SECONDS.toMillis(timestampSeconds))) {
            delete(file.page());
            return false;
        }
        return true;
    }

    /**
     * Handles a failure to read a page, which the caller treats as a miss. Only an interrupt is
     * passed on, as the query was canceled and must not go on to read from the source.
     */
    void recordFailedRead(PageId page, IOException failure)
            throws ClosedByInterruptException
    {
        if (failure instanceof ClosedByInterruptException interrupted) {
            throw interrupted;
        }
        log.debug(failure, "Failed to read page %s in %s", page, directory);
        if (failure instanceof CorruptPageException) {
            stats.recordCorruptPage();
            delete(page);
        }
        else {
            stats.recordFailedRead();
        }
    }

    void recordAccess(PageId page)
    {
        sketch.recordAccess(page.hash());
    }

    boolean contains(PageId page)
    {
        return Files.exists(path(page), NOFOLLOW_LINKS);
    }

    /**
     * Returns the length and original lookup time if the first page allows reuse and is unexpired.
     */
    Optional<BlobMetadata> rememberedLength(PageId firstPage)
            throws ClosedByInterruptException
    {
        try {
            BlobMetadata metadata = PageFile.readBlobMetadata(protection, path(firstPage), firstPage);
            if (canReuseLength(metadata)) {
                return Optional.of(metadata);
            }
        }
        catch (NoSuchFileException _) {
            return Optional.empty();
        }
        catch (IOException e) {
            recordFailedRead(firstPage, e);
        }
        return Optional.empty();
    }

    /**
     * Whether the length may be reused: its reader allowed remembering it and the original lookup is within the TTL.
     */
    boolean canReuseLength(BlobMetadata metadata)
    {
        return metadata.canRememberLength() && !isExpired(SECONDS.toMillis(metadata.timestampSeconds()));
    }

    /**
     * Returns the length of the blob according to its first page, if that page is cached.
     */
    OptionalLong blobLength(PageId firstPage)
    {
        try {
            return OptionalLong.of(PageFile.readBlobMetadata(protection, path(firstPage), firstPage).length());
        }
        catch (IOException _) {
            return OptionalLong.empty();
        }
    }

    /**
     * Stores a page. Returns false when the page could not be stored, in which case the next read
     * is a miss again.
     */
    boolean write(PageId page, BlobMetadata metadata, byte[] data, int offset, int length)
    {
        if (closed) {
            return false;
        }
        long charge = charge(PageFile.fileSize(protection, length));
        long limit = limitBytes();
        if (!tryCharge(charge, limit)) {
            stats.recordDeclinedWrite();
            LockSupport.unpark(sweeper);
            return false;
        }

        int shard = shard(page);
        boolean added = false;
        Path temporary = temporaryFile();
        try {
            shards.get(shard).ensureCreated();
            // Keep the original lookup time without making a page reloaded after expiry immediately expire.
            boolean rememberLength = page.index() == 0 && canReuseLength(metadata);
            long timestampSeconds = rememberLength ? metadata.timestampSeconds() : MILLISECONDS.toSeconds(System.currentTimeMillis());
            PageFile.write(protection, temporary, page, pageSize, metadata.length(), rememberLength, timestampSeconds, data, offset, length);
            // Unlike a move, creating a link fails when another read published the page first
            try {
                Files.createLink(path(shard, page), temporary);
            }
            catch (FileAlreadyExistsException _) {
                stats.recordDuplicateWrite();
                return true;
            }
            added = true;
            shardBytes.addAndGet(shard, charge);
            stats.recordWrite();
        }
        catch (ClosedByInterruptException _) {
            return false;
        }
        catch (IOException e) {
            log.debug(e, "Failed to write page %s in %s", page, directory);
            stats.recordFailedWrite();
            if (isDiskFull(charge)) {
                diskFull = true;
                LockSupport.unpark(sweeper);
            }
            return false;
        }
        finally {
            if (!added) {
                usedBytes.addAndGet(-charge);
            }
            deleteTemporaryFile(temporary);
        }
        if (usedBytes.get() > highWatermark(limit)) {
            LockSupport.unpark(sweeper);
        }
        return true;
    }

    // Charges only a page that fits. Charging first and undoing it would look to a reclaim like space that was freed.
    private boolean tryCharge(long charge, long limit)
    {
        long used;
        do {
            used = usedBytes.get();
            if (used + charge > limit) {
                return false;
            }
        }
        while (!usedBytes.compareAndSet(used, used + charge));
        return true;
    }

    /**
     * Returns the bytes the directory may use now. Follows what the disk space manager allows, at once when
     * that drops and slowly when it rises.
     */
    long limitBytes()
    {
        long allowedBytes = min(maxBytes, account.getAllowedBytes());
        synchronized (limitLock) {
            long now = ticker.read();
            double regrowth = maxBytes * ((double) (now - limitUpdateNanos) / REGROWTH_PERIOD_NANOS);
            currentLimit = min(allowedBytes, currentLimit + regrowth);
            limitUpdateNanos = now;
            return (long) currentLimit;
        }
    }

    // A write is only declined above the high watermark, so that it always triggers an eviction. The exception is a
    // limit close to or below the minimum: writes are then declined without an eviction, as the cache keeps its minimum.
    private long highWatermark(long limit)
    {
        return max(minBytes, min((long) (limit * 0.95), limit - maxPageCharge));
    }

    private long lowWatermark(long limit)
    {
        return max(minBytes, min((long) (limit * 0.9), highWatermark(limit)));
    }

    @Override
    public long getUsedBytes()
    {
        return usedBytes();
    }

    @Override
    public long getMinimumBytes()
    {
        return minBytes;
    }

    @Override
    public CompletableFuture<Void> reclaim(long bytes)
    {
        Reclaim reclaim = new Reclaim(max(minBytes, usedBytes() - bytes), new CompletableFuture<>());
        Reclaim previous = activeReclaim.getAndSet(reclaim);
        if (previous != null) {
            previous.done().complete(null);
        }
        if (closed) {
            // The sweeper may have looked for a request for the last time
            return completedFuture(null);
        }
        LockSupport.unpark(sweeper);
        return reclaim.done();
    }

    private void completeReclaim(Reclaim reclaim)
    {
        if (activeReclaim.compareAndSet(reclaim, null)) {
            reclaim.done().complete(null);
        }
    }

    private boolean isDiskFull(long requiredBytes)
    {
        try {
            return Files.getFileStore(directory).getUsableSpace() < requiredBytes;
        }
        catch (IOException _) {
            return false;
        }
    }

    void delete(PageId page)
    {
        long charge;
        try {
            charge = charge(Files.size(path(page)));
        }
        catch (IOException _) {
            return;
        }
        delete(page, charge);
    }

    private boolean delete(PageId page, long charge)
    {
        return delete(path(page), shard(page), charge);
    }

    private boolean delete(Path file, int shard, long charge)
    {
        try {
            if (!Files.deleteIfExists(file)) {
                return false;
            }
        }
        catch (IOException e) {
            log.debug(e, "Failed to delete page file %s", file);
            stats.recordFailedDelete();
            return false;
        }
        shardBytes.addAndGet(shard, -charge);
        usedBytes.addAndGet(-charge);
        return true;
    }

    private void sweep()
    {
        try {
            sweepUntilClosed();
        }
        finally {
            completeActiveReclaim();
        }
    }

    private void completeActiveReclaim()
    {
        Reclaim reclaim = activeReclaim.getAndSet(null);
        if (reclaim != null) {
            reclaim.done().complete(null);
        }
    }

    private void sweepUntilClosed()
    {
        boolean evicting = false;
        Reclaim lastReclaim = null;
        int fruitlessBatches = 0;
        long retryDelay = MIN_RETRY_DELAY_NANOS;
        long evictionRetryTime = System.nanoTime();
        long lastBatchTime = System.nanoTime();
        while (!closed) {
            try {
                sketch.ageIfNeeded();
                long usedBytes = this.usedBytes.get();
                if (evicting && usedBytes <= evictionTarget) {
                    evicting = false;
                    // Writes that failed in the meantime must not start another eviction
                    diskFull = false;
                }
                long limit = limitBytes();
                if (usedBytes > highWatermark(limit)) {
                    // The limit may have dropped since the eviction started
                    evictionTarget = evicting ? min(evictionTarget, lowWatermark(limit)) : lowWatermark(limit);
                    evicting = true;
                }
                else if (!evicting && diskFull && completedBatches >= batchCount) {
                    evicting = true;
                    evictionTarget = min(lowWatermark(limit), (long) (usedBytes * 0.95));
                    diskFull = false;
                    logFullDisk(usedBytes);
                }
                Reclaim reclaim = activeReclaim.get();
                // Read the used bytes again, as the request can be newer than the local value
                if (reclaim != null && usedBytes() <= reclaim.targetBytes()) {
                    completeReclaim(reclaim);
                    reclaim = null;
                }
                if (reclaim != null) {
                    evictionTarget = evicting ? min(evictionTarget, reclaim.targetBytes()) : reclaim.targetBytes();
                    evicting = true;
                    if (reclaim != lastReclaim) {
                        // Spill waits for the space, so start now even if the last eviction found nothing
                        lastReclaim = reclaim;
                        fruitlessBatches = 0;
                        evictionRetryTime = System.nanoTime();
                        retryDelay = MIN_RETRY_DELAY_NANOS;
                    }
                }
                if (!evicting) {
                    evictionRetryTime = System.nanoTime();
                    retryDelay = MIN_RETRY_DELAY_NANOS;
                }
                boolean evict = evicting && System.nanoTime() - evictionRetryTime >= 0;

                // The first pass runs without pauses, as it finds out how much space is available
                if (completedBatches >= batchCount && !evict) {
                    long pause = SWEEP_INTERVAL_NANOS / batchCount - (System.nanoTime() - lastBatchTime);
                    if (pause > 0) {
                        pause = min(pause, MAX_PAUSE_NANOS);
                        if (evicting) {
                            pause = min(pause, max(1, evictionRetryTime - System.nanoTime()));
                        }
                        LockSupport.parkNanos(this, pause);
                        continue;
                    }
                }

                long evictedBytes = sweepBatch(evict);
                lastBatchTime = System.nanoTime();
                if (evictedBytes > 0) {
                    fruitlessBatches = 0;
                    retryDelay = MIN_RETRY_DELAY_NANOS;
                }
                else if (evict) {
                    fruitlessBatches++;
                }
                if (fruitlessBatches > batchCount) {
                    // Every batch is within its limit or fails to delete pages, so do not spin
                    if (reclaim != null) {
                        completeReclaim(reclaim);
                        // Evict no further than the limit requires from now on
                        evicting = false;
                    }
                    fruitlessBatches = 0;
                    if (storedBytes() <= evictionTarget) {
                        // Writes in progress hold the space above the target. Retry soon, as their pages
                        // can be evicted once they are stored.
                        evictionRetryTime = System.nanoTime() + MIN_RETRY_DELAY_NANOS;
                        retryDelay = MIN_RETRY_DELAY_NANOS;
                    }
                    else {
                        evictionRetryTime = System.nanoTime() + retryDelay;
                        retryDelay = min(retryDelay * 2, SWEEP_INTERVAL_NANOS);
                    }
                }

                if (nextBatch == 0) {
                    logFailedShards();
                    saveSketch();
                }
            }
            catch (Throwable e) {
                log.error(e, "Failed to sweep cache directory %s", directory);
                // Spill must not wait for a sweeper that pauses
                completeActiveReclaim();
                evicting = false;
                lastBatchTime = System.nanoTime();
                LockSupport.parkNanos(this, MAX_PAUSE_NANOS);
            }
        }
    }

    /**
     * Sweeps the next batch of shards and returns the number of bytes evicted.
     */
    private long sweepBatch(boolean evict)
    {
        List<StoredPage> pages = new ArrayList<>();
        int firstShard = nextBatch * shardsPerBatch;
        for (int shard = firstShard; shard < firstShard + shardsPerBatch && !closed; shard++) {
            if (shards.get(shard).isCreated()) {
                sweepShard(shard, pages);
            }
        }
        nextBatch = (nextBatch + 1) % batchCount;
        completedBatches = min(completedBatches + 1, batchCount);
        if (!evict) {
            return 0;
        }

        // Pages are spread evenly, so once all batches use at most their part of the target the whole
        // directory does too. Evicting no further than that keeps the popular pages of each batch.
        long batchBytes = pages.stream().mapToLong(StoredPage::charge).sum();
        long excess = min(batchBytes - evictionTarget / batchCount, usedBytes.get() - evictionTarget);
        long evictedBytes = 0;
        if (excess > 0) {
            pages.sort(EVICTION_ORDER);
            for (StoredPage page : pages) {
                if (evictedBytes >= excess || closed) {
                    break;
                }
                if (delete(page.page(), page.charge())) {
                    evictedBytes += page.charge();
                    stats.recordEviction(page.charge());
                }
            }
        }
        return evictedBytes;
    }

    /**
     * Deletes the expired and unreadable pages of a shard, corrects its accounting, and adds the remaining pages to the list.
     */
    private void sweepShard(int shard, List<StoredPage> pages)
    {
        long accountedBytes = shardBytes.get(shard);
        long actualBytes = 0;
        List<StoredPage> expired = new ArrayList<>();
        List<UnreadableFile> unreadable = new ArrayList<>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(shards.get(shard).path())) {
            for (Path file : files) {
                String fileName = file.getFileName().toString();
                Optional<PageId> page = PageId.fromFileName(fileName.substring(0, suffixStart(fileName)));
                if (page.isEmpty() || shard(page.get()) != shard) {
                    continue;
                }
                BasicFileAttributes attributes;
                try {
                    attributes = Files.readAttributes(file, BasicFileAttributes.class, NOFOLLOW_LINKS);
                }
                catch (NoSuchFileException _) {
                    continue;
                }
                if (!isReadable(fileName)) {
                    UnreadableFile unreadableFile = new UnreadableFile(file, charge(attributes.size()));
                    actualBytes += unreadableFile.charge();
                    unreadable.add(unreadableFile);
                    continue;
                }
                long writeTimeMillis = attributes.lastModifiedTime().toMillis();
                // Access counts are copied, as sorting requires that they do not change
                StoredPage storedPage = new StoredPage(page.get(), charge(attributes.size()), sketch.accesses(page.get().hash()), writeTimeMillis);
                actualBytes += storedPage.charge();
                (isExpired(writeTimeMillis) ? expired : pages).add(storedPage);
            }
        }
        catch (IOException | DirectoryIteratorException e) {
            log.debug(e, "Failed to list cache directory %s", shards.get(shard).path());
            failedShards++;
            stats.recordFailedScan();
            return;
        }
        // Pages added or deleted while listing may be counted twice or not at all. That is all the
        // error that remains, as the next sweep removes it again.
        shardBytes.addAndGet(shard, actualBytes - accountedBytes);
        usedBytes.addAndGet(actualBytes - accountedBytes);
        for (StoredPage page : expired) {
            if (delete(page.page(), page.charge())) {
                stats.recordExpiredPage();
            }
        }
        for (UnreadableFile file : unreadable) {
            delete(file.path(), shard, file.charge());
        }
    }

    /**
     * Bytes charged to the shards, without the space reserved by writes in progress.
     */
    private long storedBytes()
    {
        long storedBytes = 0;
        for (int shard = 0; shard < SHARD_COUNT; shard++) {
            storedBytes += shardBytes.get(shard);
        }
        return storedBytes;
    }

    private void logFullDisk(long usedBytes)
    {
        if (System.nanoTime() - nextDiskFullLogTime < 0) {
            return;
        }
        nextDiskFullLogTime = System.nanoTime() + SWEEP_INTERVAL_NANOS;
        log.warn(
                "The disk of cache directory %s is full, although the cache uses only %s of its maximum size %s. Evicting pages to make space.",
                directory,
                succinctBytes(max(0, usedBytes)),
                succinctBytes(maxBytes));
    }

    // Only logs the first of consecutive passes with failures, as a broken disk fails all of them
    private void logFailedShards()
    {
        if (failedShards > 0 && !failedShardsLogged) {
            log.warn("Failed to list %s directories in %s, their pages may not be counted or evicted", failedShards, directory);
        }
        failedShardsLogged = failedShards > 0;
        failedShards = 0;
    }

    private void saveSketch()
    {
        try {
            sketch.save(temporaryFile(), sketchFile);
            failedSaveLogged = false;
        }
        catch (IOException e) {
            if (!failedSaveLogged) {
                log.warn(e, "Failed to save access counts of cache directory %s", directory);
            }
            failedSaveLogged = true;
        }
    }

    Path catalogDirectory()
    {
        return catalogDirectory;
    }

    long maxBytes()
    {
        return maxBytes;
    }

    long usedBytes()
    {
        return max(0, usedBytes.get());
    }

    /**
     * Whether all pages from before the last restart have been accounted for.
     */
    boolean isInitialized()
    {
        return completedBatches >= batchCount;
    }

    @VisibleForTesting
    Path path(PageId page)
    {
        return path(shard(page), page);
    }

    private Path path(int shard, PageId page)
    {
        return shards.get(shard).path().resolve(page.fileName() + protection.fileSuffix());
    }

    /**
     * Stops writing and evicting pages. Open pages remain readable, and all pages are kept for the
     * next start.
     */
    @Override
    public synchronized void close()
            throws IOException
    {
        if (closed) {
            return;
        }
        closed = true;
        LockSupport.unpark(sweeper);
        try (lock) {
            // The lock must not be released while the sweeper still deletes pages
            joinUninterruptibly(sweeper);
            account.close();
            saveSketch();
        }
    }

    private boolean isExpired(long writeTimeMillis)
    {
        return System.currentTimeMillis() - writeTimeMillis > ttlMillis;
    }

    private Path temporaryFile()
    {
        return temporaryDirectory.resolve(UUID.randomUUID().toString());
    }

    private static void deleteTemporaryFile(Path file)
    {
        try {
            Files.deleteIfExists(file);
        }
        catch (IOException e) {
            // Deleted at the next start
            log.debug(e, "Failed to delete temporary file %s", file);
        }
    }

    static void closeQuietly(PageFile file)
    {
        try {
            file.close();
        }
        catch (IOException e) {
            log.debug(e, "Failed to close page %s", file.page());
        }
    }

    private boolean isReadable(String fileName)
    {
        return fileName.substring(suffixStart(fileName)).equals(protection.fileSuffix());
    }

    private static int suffixStart(String fileName)
    {
        int suffixStart = fileName.indexOf('.');
        return suffixStart < 0 ? fileName.length() : suffixStart;
    }

    private static int shard(PageId page)
    {
        return (int) (page.hash() >>> 52);
    }

    /**
     * Disk space accounted for a file of the given size.
     */
    @VisibleForTesting
    static long charge(long fileSize)
    {
        return max(MIN_PAGE_CHARGE, Math.ceilDiv(fileSize, (long) DISK_BLOCK_SIZE) * DISK_BLOCK_SIZE);
    }

    private static final class Shard
    {
        private final Path path;
        // Shards are never removed. Publish the directory to the sweeper before linking any pages.
        private volatile boolean created;

        public Shard(Path path, boolean created)
        {
            this.path = path;
            this.created = created;
        }

        public Path path()
        {
            return path;
        }

        public boolean isCreated()
        {
            return created;
        }

        public void ensureCreated()
                throws IOException
        {
            if (created) {
                return;
            }
            try {
                Files.createDirectory(path);
            }
            catch (FileAlreadyExistsException e) {
                // Another writer may have created the shard
                if (!Files.isDirectory(path, NOFOLLOW_LINKS)) {
                    throw e;
                }
            }
            created = true;
        }
    }

    private record Reclaim(long targetBytes, CompletableFuture<Void> done) {}

    private record StoredPage(PageId page, long charge, int accesses, long writeTimeMillis) {}

    // Written with a key that no longer exists, or with another protection
    private record UnreadableFile(Path path, long charge) {}

    private record DirectoryLock(Path directory, FileChannel channel)
            implements Closeable
    {
        // The operating system releases the lock of a file when the process closes any channel of it,
        // so a directory in use by this process must be detected without opening the file
        private static final Set<Path> LOCKED_BY_PROCESS = ConcurrentHashMap.newKeySet();

        public static DirectoryLock acquire(Path directory)
                throws IOException
        {
            Path realDirectory = directory.toRealPath();
            if (!LOCKED_BY_PROCESS.add(realDirectory)) {
                throw alreadyInUse(directory);
            }
            try {
                FileChannel channel = FileChannel.open(realDirectory.resolve("cache.lock"), CREATE, WRITE);
                try {
                    if (channel.tryLock() == null) {
                        throw alreadyInUse(directory);
                    }
                    return new DirectoryLock(realDirectory, channel);
                }
                catch (Throwable e) {
                    try (channel) {
                        throw e;
                    }
                }
            }
            catch (Throwable e) {
                LOCKED_BY_PROCESS.remove(realDirectory);
                throw e;
            }
        }

        private static IllegalStateException alreadyInUse(Path directory)
        {
            return new IllegalStateException("Cache directory is already in use by this or another server: " + directory);
        }

        @Override
        public void close()
                throws IOException
        {
            try {
                channel.close();
            }
            finally {
                LOCKED_BY_PROCESS.remove(directory);
            }
        }
    }
}
