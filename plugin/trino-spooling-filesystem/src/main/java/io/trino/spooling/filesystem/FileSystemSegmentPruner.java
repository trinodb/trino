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
package io.trino.spooling.filesystem;

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.spi.security.ConnectorIdentity;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

public class FileSystemSegmentPruner
{
    private final Logger log = Logger.get(FileSystemSegmentPruner.class);

    private final TrinoFileSystem fileSystem;
    private final FileSystemLayout layout;
    private final ScheduledExecutorService executor;
    private final ExecutorService listingExecutor;
    private final ExecutorService deleteExecutor;
    private final Semaphore inFlightDeleteBatches;
    private final boolean enabled;
    private final Duration interval;
    private final Location rootLocation;
    private final long batchSize;
    private final int pruningThreads;
    private final AtomicBoolean closed = new AtomicBoolean();

    @Inject
    public FileSystemSegmentPruner(
            FileSystemSpoolingConfig config,
            TrinoFileSystemFactory fileSystemFactory,
            FileSystemLayout layout,
            @ForSegmentPruner ScheduledExecutorService executor,
            @ForSegmentPrunerListing ExecutorService listingExecutor,
            @ForSegmentPrunerDelete ExecutorService deleteExecutor)
    {
        this.fileSystem = requireNonNull(fileSystemFactory, "fileSystemFactory is null")
                .create(ConnectorIdentity.ofUser("ignored"));
        this.layout = requireNonNull(layout, "layout is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.listingExecutor = requireNonNull(listingExecutor, "listingExecutor is null");
        this.deleteExecutor = requireNonNull(deleteExecutor, "deleteExecutor is null");
        this.enabled = config.isPruningEnabled();
        this.interval = config.getPruningInterval();
        this.batchSize = config.getPruningBatchSize();
        this.pruningThreads = config.getPruningThreads();
        this.rootLocation = Location.of(config.getLocation());
        this.inFlightDeleteBatches = new Semaphore(pruningThreads * 2);
    }

    @PostConstruct
    public void start()
    {
        if (!enabled) {
            return;
        }

        log.info("Started expired segment pruning with interval %s, batch size %d, and %d threads", interval, batchSize, pruningThreads);
        executor.scheduleAtFixedRate(this::prune, 0, interval.toMillis(), MILLISECONDS);
    }

    @PreDestroy
    public void shutdown()
    {
        if (closed.compareAndSet(false, true)) {
            executor.shutdownNow();
            cancelPendingTasks(listingExecutor.shutdownNow());
            cancelPendingTasks(deleteExecutor.shutdownNow());
        }
    }

    private static void cancelPendingTasks(List<Runnable> pendingTasks)
    {
        for (Runnable task : pendingTasks) {
            if (task instanceof Future<?> future) {
                future.cancel(false);
            }
        }
    }

    private void prune()
    {
        try {
            pruneExpiredBefore(Instant.now().truncatedTo(ChronoUnit.SECONDS));
        }
        catch (RuntimeException e) {
            log.error(e, "Failed to prune expired segments");
        }
    }

    @VisibleForTesting
    long pruneExpiredBefore(Instant expiredBefore)
    {
        if (closed.get()) {
            return 0;
        }

        List<Location> searchPaths = layout.searchPaths(rootLocation);
        List<Future<Long>> partitionFutures = new ArrayList<>(searchPaths.size());
        for (Location location : searchPaths) {
            if (closed.get()) {
                break;
            }
            try {
                partitionFutures.add(listingExecutor.submit(() -> {
                    log.debug("Pruning location: %s", location);
                    return doPrune(expiredBefore, location);
                }));
            }
            catch (RejectedExecutionException e) {
                if (!closed.get()) {
                    log.warn(e, "Failed to schedule pruning for location %s", location);
                }
                break;
            }
        }

        long pruned = 0;
        for (Future<Long> future : partitionFutures) {
            pruned += awaitFuture(future);
        }
        return pruned;
    }

    private long doPrune(Instant expiredBefore, Location location)
    {
        List<Future<Long>> deleteFutures = new ArrayList<>();
        int initialCapacity = (int) min(batchSize, 1024);

        try {
            List<Location> expiredSegments = new ArrayList<>(initialCapacity);
            OrderDetectingFileIterator iterator = new OrderDetectingFileIterator(fileSystem.listFiles(location));
            while (!closed.get() && iterator.hasNext()) {
                FileEntry file = iterator.next();
                Optional<Instant> handle = layout.getExpiration(file.location());
                // Not a spooled segment
                if (handle.isEmpty()) {
                    continue;
                }

                if (handle.get().isBefore(expiredBefore)) {
                    expiredSegments.add(file.location());
                    if (expiredSegments.size() >= batchSize) {
                        Future<Long> deleteFuture = submitDeleteBatch(expiredBefore, expiredSegments);
                        if (deleteFuture != null) {
                            deleteFutures.add(deleteFuture);
                        }
                        expiredSegments = new ArrayList<>(initialCapacity);
                    }
                }
                else if (iterator.isOrdered()) {
                    // First non expired segment was found, no need to check the rest
                    // since no out-of-order entries have been seen so far.
                    break;
                }
            }
            if (!expiredSegments.isEmpty() && !closed.get()) {
                Future<Long> deleteFuture = submitDeleteBatch(expiredBefore, expiredSegments);
                if (deleteFuture != null) {
                    deleteFutures.add(deleteFuture);
                }
            }
        }
        catch (IOException e) {
            log.error(e, "Failed to prune segments in location %s", location);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        long pruned = 0;
        for (Future<Long> future : deleteFutures) {
            pruned += awaitFuture(future);
        }
        return pruned;
    }

    private Future<Long> submitDeleteBatch(Instant expiredBefore, List<Location> expiredSegments)
            throws InterruptedException
    {
        if (expiredSegments.isEmpty() || closed.get()) {
            return null;
        }
        inFlightDeleteBatches.acquire();
        boolean submitted = false;
        try {
            Future<Long> future = deleteExecutor.submit(() -> {
                try {
                    return pruneExpiredSegments(expiredBefore, expiredSegments);
                }
                finally {
                    inFlightDeleteBatches.release();
                }
            });
            submitted = true;
            return future;
        }
        catch (RejectedExecutionException e) {
            if (!closed.get()) {
                log.warn(e, "Failed to schedule deletion of %d expired segments", expiredSegments.size());
            }
            return null;
        }
        finally {
            if (!submitted) {
                inFlightDeleteBatches.release();
            }
        }
    }

    private long pruneExpiredSegments(Instant expiredBefore, List<Location> expiredSegments)
    {
        if (expiredSegments.isEmpty()) {
            return 0;
        }

        try {
            int count = expiredSegments.size();

            Instant oldest = layout.getExpiration(expiredSegments.getFirst())
                    .orElseThrow(() -> new IllegalStateException("No expiration time found for " + expiredSegments.getFirst()));
            Instant newest = layout.getExpiration(expiredSegments.getLast())
                    .orElseThrow(() -> new IllegalStateException("No expiration time found for " + expiredSegments.getLast()));
            fileSystem.deleteFiles(expiredSegments);
            log.info("Pruned %d segments expired before %s [oldest: %s, newest: %s]", count, expiredBefore, oldest, newest);
            return count;
        }
        catch (IOException e) {
            log.warn(e, "Failed to delete %d expired segments", expiredSegments.size());
            return 0;
        }
        catch (Exception e) {
            log.error(e, "Unexpected error while pruning expired segments");
            return 0;
        }
    }

    private long awaitFuture(Future<Long> future)
    {
        try {
            return future.get();
        }
        catch (CancellationException e) {
            return 0;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return 0;
        }
        catch (ExecutionException e) {
            log.error(e.getCause(), "Unexpected error while pruning expired segments");
            return 0;
        }
    }

    private static class OrderDetectingFileIterator
            implements FileIterator
    {
        private final FileIterator delegate;
        private String lastFileName;
        private boolean ordered = true;

        public OrderDetectingFileIterator(FileIterator delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        @Override
        public boolean hasNext()
                throws IOException
        {
            return delegate.hasNext();
        }

        @Override
        public FileEntry next()
                throws IOException
        {
            FileEntry next = delegate.next();
            String fileName = next.location().fileName();
            // Switch ordered to false if the files listing order is broken
            if (ordered && lastFileName != null && lastFileName.compareTo(fileName) > 0) {
                ordered = false;
            }
            lastFileName = fileName;
            return next;
        }

        public boolean isOrdered()
        {
            return ordered;
        }
    }
}
