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
import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.blob.cache.local.PageFile.BlobMetadata;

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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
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
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * The pages stored in one configured directory:
 * <pre>
 * v1/cache.lock          held while the directory is in use
 * v1/access.sketch       access counts, saved so that a restart does not forget which pages are popular
 * v1/catalogs/           identity of each catalog, see {@link CatalogSalt}
 * v1/tmp/                pages being written, emptied at startup
 * v1/data/000 .. fff/    one immutable file per page, see {@link PageFile}
 * </pre>
 * The files are the only index of the cache. A read opens the file its page would have, without
 * taking a lock, and any failure to do so is a miss.
 * <p>
 * A single thread visits every shard once per scheduled sweep to delete expired pages and
 * correct the accounting. When the directory or its disk is nearly full, it also evicts the
 * least popular pages. Extra eviction passes keep their own place and skip shards last found
 * empty. Reads and writes never wait for the sweeper: when it falls behind, writes are declined.
 */
@ThreadSafe
final class CacheDirectory
        implements Closeable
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
    private static final Duration SWEEP_INTERVAL = new Duration(1, HOURS);
    private static final long MAX_PAUSE_NANOS = MINUTES.toNanos(1);
    private static final long MIN_RETRY_DELAY_NANOS = SECONDS.toNanos(1);

    private static final Comparator<StoredPage> EVICTION_ORDER = Comparator.comparingInt(StoredPage::accesses)
            .thenComparingLong(StoredPage::writeTimeMillis);

    private final Path directory;
    private final int pageSize;
    private final long ttlMillis;
    private final PageProtection protection;
    private final DiskStats stats;

    private final long maxBytes;
    private final long highWatermark;
    private final long lowWatermark;

    private final DirectoryLock lock;
    private final Path temporaryDirectory;
    private final Path catalogDirectory;
    private final Path sketchFile;
    private final List<Path> shards;
    private final AccessSketch sketch;

    // Every page is charged to its shard and to the total. The two are updated one after the other,
    // so a sweep can be off by a concurrent write or delete, which the next sweep corrects.
    private final AtomicLongArray shardBytes = new AtomicLongArray(SHARD_COUNT);
    private final AtomicLong usedBytes = new AtomicLong();

    // The sweeper sets 1 before listing a shard. Publishing a page, a failed listing or
    // finding any pages clears the hint.
    private final AtomicIntegerArray emptyShards = new AtomicIntegerArray(SHARD_COUNT);

    private final long sweepIntervalNanos;
    private final Thread sweeper;
    private final int batchCount;
    private final int shardsPerBatch;
    // Set by a write that failed because the disk is full, although the cache is within its limit
    private volatile boolean diskFull;
    // Only accessed by the sweeper
    private long evictionTarget;
    private long nextDiskFullLogTime = System.nanoTime();
    private int failedShards;
    private boolean failedShardsLogged;
    private boolean failedSaveLogged;
    private volatile int completedBatches;
    private volatile boolean closed;

    CacheDirectory(Path root, long maxBytes, int pageSize, Duration ttl, PageProtection protection, DiskStats stats)
            throws IOException
    {
        this(root, maxBytes, pageSize, ttl, protection, stats, SWEEP_INTERVAL);
    }

    @VisibleForTesting
    CacheDirectory(Path root, long maxBytes, int pageSize, Duration ttl, PageProtection protection, DiskStats stats, Duration sweepInterval)
            throws IOException
    {
        checkArgument(maxBytes > 0, "maxBytes is not positive");
        this.maxBytes = maxBytes;
        this.pageSize = pageSize;
        this.protection = requireNonNull(protection, "protection is null");
        // A write is only declined above the high watermark, so that it always triggers an eviction
        long maxPageCharge = charge(PageFile.fileSize(protection, pageSize));
        this.highWatermark = max(0, min((long) (maxBytes * 0.95), maxBytes - maxPageCharge));
        this.lowWatermark = min((long) (maxBytes * 0.9), highWatermark);
        this.ttlMillis = ttl.toMillis();
        this.sweepIntervalNanos = sweepInterval.roundTo(NANOSECONDS);
        this.stats = requireNonNull(stats, "stats is null");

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
            this.shards = createShards(dataDirectory);
            this.sketch = AccessSketch.load(sketchFile, maxBytes / min(pageSize, TYPICAL_PAGE_SIZE));

            // Pages are evicted relative to others of the same batch, so a batch must hold enough of them
            long batches = clamp(lowWatermark / ((long) MIN_PAGES_PER_BATCH * maxPageCharge), 1, SHARD_COUNT);
            this.batchCount = (int) Long.highestOneBit(batches);
            this.shardsPerBatch = SHARD_COUNT / batchCount;

            this.sweeper = Thread.ofPlatform()
                    .name("local-blob-cache-" + root)
                    .daemon()
                    .unstarted(this::sweep);
            sweeper.start();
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
     * Creates the missing shards. They are never deleted, so writes do not have to create them.
     * <p>
     * The size of shards from a previous run is not known until they are swept. Until then they are
     * assumed to use up their part of the limit, so that writes can not exceed it.
     */
    private List<Path> createShards(Path dataDirectory)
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
        ImmutableList.Builder<Path> shards = ImmutableList.builderWithExpectedSize(SHARD_COUNT);
        for (int i = 0; i < SHARD_COUNT; i++) {
            String name = "%03x".formatted(i);
            Path shard = dataDirectory.resolve(name);
            if (existing.contains(name)) {
                long assumedBytes = maxBytes / SHARD_COUNT + 1;
                shardBytes.set(i, assumedBytes);
                usedBytes.addAndGet(assumedBytes);
            }
            else {
                Files.createDirectory(shard);
            }
            shards.add(shard);
        }
        return shards.build();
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
            if (metadata.canRememberLength() && !isExpired(SECONDS.toMillis(metadata.timestampSeconds()))) {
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
        if (usedBytes.addAndGet(charge) > maxBytes) {
            usedBytes.addAndGet(-charge);
            stats.recordDeclinedWrite();
            LockSupport.unpark(sweeper);
            return false;
        }

        boolean added = false;
        Path temporary = temporaryFile();
        try {
            // Keep the original lookup time without making a page reloaded after expiry immediately expire.
            boolean rememberLength = page.index() == 0 && metadata.canRememberLength() && !isExpired(SECONDS.toMillis(metadata.timestampSeconds()));
            long timestampSeconds = rememberLength ? metadata.timestampSeconds() : MILLISECONDS.toSeconds(System.currentTimeMillis());
            PageFile.write(protection, temporary, page, pageSize, metadata.length(), rememberLength, timestampSeconds, data, offset, length);
            // Unlike a move, creating a link fails when another read published the page first
            Files.createLink(path(page), temporary);
            added = true;
            int shard = shard(page);
            emptyShards.set(shard, 0);
            shardBytes.addAndGet(shard, charge);
            stats.recordWrite();
        }
        catch (FileAlreadyExistsException _) {
            stats.recordDuplicateWrite();
            return true;
        }
        catch (ClosedByInterruptException _) {
            return false;
        }
        catch (IOException e) {
            log.debug(e, "Failed to write page %s in %s", page, directory);
            stats.recordFailedWrite();
            if (isDiskFull(charge)) {
                signalDiskFull();
            }
            return false;
        }
        finally {
            if (!added) {
                usedBytes.addAndGet(-charge);
            }
            deleteTemporaryFile(temporary);
        }
        if (usedBytes.get() > highWatermark) {
            LockSupport.unpark(sweeper);
        }
        return true;
    }

    @VisibleForTesting
    void signalDiskFull()
    {
        diskFull = true;
        LockSupport.unpark(sweeper);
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
        int nextScheduledBatch = 0;
        int nextEvictionBatch = 0;
        boolean evicting = false;
        int fruitlessBatches = 0;
        long retryDelay = MIN_RETRY_DELAY_NANOS;
        long evictionRetryTime = System.nanoTime();
        long lastScheduledBatchTime = System.nanoTime();
        while (!closed) {
            try {
                sketch.ageIfNeeded();
                // A delete and a concurrent sweep can temporarily subtract the same charge twice.
                // Use the nonnegative total so the disk-full eviction target remains reachable.
                long usedBytes = usedBytes();
                if (evicting && usedBytes <= evictionTarget) {
                    evicting = false;
                    // Writes that failed in the meantime must not start another eviction
                    diskFull = false;
                }
                if (!evicting && usedBytes > highWatermark) {
                    evicting = true;
                    evictionTarget = lowWatermark;
                }
                else if (!evicting && diskFull && completedBatches >= batchCount) {
                    evicting = true;
                    evictionTarget = min(lowWatermark, (long) (usedBytes * 0.95));
                    diskFull = false;
                    logFullDisk(usedBytes);
                }
                if (!evicting) {
                    evictionRetryTime = System.nanoTime();
                    retryDelay = MIN_RETRY_DELAY_NANOS;
                }
                boolean evictionDue = evicting && System.nanoTime() - evictionRetryTime >= 0;

                // The first pass runs without pauses, as it finds out how much space is available
                long pause = sweepIntervalNanos / batchCount - (System.nanoTime() - lastScheduledBatchTime);
                boolean initializing = completedBatches < batchCount;
                boolean scheduled = initializing || pause <= 0;
                if (!scheduled && !evictionDue) {
                    pause = min(pause, MAX_PAUSE_NANOS);
                    if (evicting) {
                        pause = min(pause, max(1, evictionRetryTime - System.nanoTime()));
                    }
                    LockSupport.parkNanos(this, pause);
                    continue;
                }

                // Keep the hourly sweep independent of extra eviction passes, even under continuous pressure.
                int batch = scheduled ? nextScheduledBatch : nextEvictionBatch;
                // A scheduled batch can also evict, but only the next eviction batch advances
                // the cursor and counts toward a full pass without progress.
                boolean evictionTurn = evictionDue && batch == nextEvictionBatch;
                boolean scanEmptyShards = scheduled || usedBytes == 0;
                long evictedBytes = sweepBatch(batch, evictionDue, scheduled, scanEmptyShards);
                if (scheduled) {
                    lastScheduledBatchTime = System.nanoTime();
                    nextScheduledBatch = (nextScheduledBatch + 1) % batchCount;
                    completedBatches = min(completedBatches + 1, batchCount);
                }
                if (initializing || evictionTurn) {
                    nextEvictionBatch = (batch + 1) % batchCount;
                }
                if (evictedBytes > 0) {
                    fruitlessBatches = 0;
                    retryDelay = MIN_RETRY_DELAY_NANOS;
                }
                else if (evictionTurn) {
                    fruitlessBatches++;
                }
                if (fruitlessBatches > batchCount) {
                    // Every batch is within its limit or fails to delete pages, so do not spin
                    fruitlessBatches = 0;
                    evictionRetryTime = System.nanoTime() + retryDelay;
                    retryDelay = min(retryDelay * 2, SWEEP_INTERVAL.roundTo(NANOSECONDS));
                }

                if (batch == batchCount - 1) {
                    if (scheduled) {
                        logFailedShards();
                    }
                    saveSketch();
                }
            }
            catch (Throwable e) {
                log.error(e, "Failed to sweep cache directory %s", directory);
                lastScheduledBatchTime = System.nanoTime();
                LockSupport.parkNanos(this, MAX_PAUSE_NANOS);
            }
        }
    }

    /**
     * Sweeps a batch of shards and returns the number of bytes evicted.
     */
    private long sweepBatch(int batch, boolean evict, boolean scheduled, boolean scanEmptyShards)
    {
        List<StoredPage> pages = new ArrayList<>();
        int firstShard = batch * shardsPerBatch;
        for (int shard = firstShard; shard < firstShard + shardsPerBatch && !closed; shard++) {
            // Only skip shards observed empty on disk with no accounted bytes. A zero balance alone
            // can be the result of a concurrent delete. Scheduled sweeps also find external changes.
            if (scanEmptyShards || emptyShards.get(shard) == 0 || shardBytes.get(shard) != 0) {
                sweepShard(shard, pages, scheduled);
            }
        }
        if (!evict || pages.isEmpty()) {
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
     * Deletes the expired and unreadable pages of a shard, corrects its accounting,
     * records whether it is empty and adds the remaining pages to the list.
     */
    private void sweepShard(int shard, List<StoredPage> pages, boolean scheduled)
    {
        // Set the hint before listing so a concurrent publication can clear it even when the
        // directory stream misses the new link and a concurrent delete cancels its charge.
        emptyShards.set(shard, 1);
        long accountedBytes = shardBytes.get(shard);
        long actualBytes = 0;
        List<StoredPage> expired = new ArrayList<>();
        List<UnreadableFile> unreadable = new ArrayList<>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(shards.get(shard))) {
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
            emptyShards.set(shard, 0);
            log.debug(e, "Failed to list cache directory %s", shards.get(shard));
            // Only scheduled sweeps count toward the warning, so eviction passes do not count a directory twice.
            if (scheduled) {
                failedShards++;
            }
            stats.recordFailedScan();
            return;
        }
        if (actualBytes != 0) {
            emptyShards.set(shard, 0);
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

    private void logFullDisk(long usedBytes)
    {
        if (System.nanoTime() - nextDiskFullLogTime < 0) {
            return;
        }
        nextDiskFullLogTime = System.nanoTime() + SWEEP_INTERVAL.roundTo(NANOSECONDS);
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
            log.warn("Failed to list %s of %s directories in %s, their pages are not evicted", failedShards, SHARD_COUNT, directory);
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
        return shards.get(shard(page)).resolve(page.fileName() + protection.fileSuffix());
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
