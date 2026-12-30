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
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.spi.security.ConnectorIdentity;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.weakref.jmx.Managed;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

public final class AsyncSegmentDeleter
{
    private static final Logger log = Logger.get(AsyncSegmentDeleter.class);
    private static final int BATCH_SIZE = 1000;
    private static final long POLL_TIMEOUT_MILLIS = 100;
    private static final long SHUTDOWN_TIMEOUT_MILLIS = 5_000;
    private static final long DROP_WARNING_INTERVAL_NANOS = SECONDS.toNanos(30);

    private final TrinoFileSystem fileSystem;
    private final int batchSize;
    private final int maxPending;
    private final int deleteThreads;
    private final ArrayBlockingQueue<Location> pendingLocations;
    private final ExecutorService executor;

    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong droppedCount = new AtomicLong();
    private final AtomicLong deletedCount = new AtomicLong();
    private final AtomicLong failedBatchCount = new AtomicLong();
    private final AtomicInteger inFlightSegments = new AtomicInteger();
    private final AtomicLong lastDropWarningNanos = new AtomicLong(System.nanoTime() - DROP_WARNING_INTERVAL_NANOS);
    private volatile long shutdownDeadlineNanos;
    private boolean started;

    @Inject
    public AsyncSegmentDeleter(FileSystemSpoolingConfig config, TrinoFileSystemFactory fileSystemFactory)
    {
        this(requireNonNull(fileSystemFactory, "fileSystemFactory is null")
                        .create(ConnectorIdentity.ofUser("ignored")),
                BATCH_SIZE,
                requireNonNull(config, "config is null").getExplicitAckMaxPending(),
                config.getExplicitAckThreads());
    }

    @VisibleForTesting
    AsyncSegmentDeleter(TrinoFileSystem fileSystem, int batchSize, int maxPending, int deleteThreads)
    {
        this.fileSystem = requireNonNull(fileSystem, "fileSystem is null");
        checkArgument(batchSize >= 1, "batchSize must be at least 1: %s", batchSize);
        checkArgument(maxPending >= 1, "maxPending must be at least 1: %s", maxPending);
        checkArgument(deleteThreads >= 1, "deleteThreads must be at least 1: %s", deleteThreads);
        this.batchSize = batchSize;
        this.maxPending = maxPending;
        this.deleteThreads = deleteThreads;
        this.pendingLocations = new ArrayBlockingQueue<>(maxPending);
        this.executor = Executors.newFixedThreadPool(deleteThreads, daemonThreadsNamed("spooling-ack-deleter-%s"));
    }

    @PostConstruct
    public synchronized void start()
    {
        if (started || closed.get()) {
            return;
        }
        started = true;
        for (int i = 0; i < deleteThreads; i++) {
            executor.execute(this::workerLoop);
        }
    }

    public void enqueue(Location location)
    {
        requireNonNull(location, "location is null");
        if (closed.get()) {
            droppedCount.incrementAndGet();
            return;
        }
        if (!pendingLocations.offer(location)) {
            long dropped = droppedCount.incrementAndGet();
            logDrop(location, dropped);
            return;
        }
        if (closed.get() && pendingLocations.remove(location)) {
            droppedCount.incrementAndGet();
        }
    }

    private void logDrop(Location location, long totalDropped)
    {
        long now = System.nanoTime();
        long previous = lastDropWarningNanos.get();
        if (now - previous >= DROP_WARNING_INTERVAL_NANOS && lastDropWarningNanos.compareAndSet(previous, now)) {
            log.warn("Segment acknowledgment queue is full (capacity %d), dropping acknowledgment for %s (total dropped: %d)", maxPending, location, totalDropped);
        }
        else {
            log.debug("Segment acknowledgment queue is full (capacity %d), dropping acknowledgment for %s (total dropped: %d)", maxPending, location, totalDropped);
        }
    }

    private void workerLoop()
    {
        List<Location> batch = new ArrayList<>(batchSize);
        while (true) {
            batch.clear();
            Location first;
            if (closed.get()) {
                if (System.nanoTime() >= shutdownDeadlineNanos) {
                    return;
                }
                first = pendingLocations.poll();
                if (first == null) {
                    return;
                }
            }
            else {
                try {
                    first = pendingLocations.poll(POLL_TIMEOUT_MILLIS, MILLISECONDS);
                    if (first == null) {
                        continue;
                    }
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            batch.add(first);
            pendingLocations.drainTo(batch, batchSize - 1);
            deleteBatch(batch);
        }
    }

    private void deleteBatch(List<Location> batch)
    {
        int count = batch.size();
        inFlightSegments.addAndGet(count);
        try {
            fileSystem.deleteFiles(batch);
            deletedCount.addAndGet(count);
        }
        catch (IOException e) {
            failedBatchCount.incrementAndGet();
            log.warn(e, "Failed to delete a batch of %d acknowledged segments (first: %s)", count, batch.getFirst());
        }
        catch (Exception e) {
            failedBatchCount.incrementAndGet();
            log.error(e, "Unexpected error while deleting a batch of %d acknowledged segments (first: %s)", count, batch.getFirst());
        }
        finally {
            inFlightSegments.addAndGet(-count);
        }
    }

    @PreDestroy
    public void shutdown()
    {
        boolean wasStarted;
        synchronized (this) {
            if (closed.get()) {
                return;
            }
            shutdownDeadlineNanos = System.nanoTime() + MILLISECONDS.toNanos(SHUTDOWN_TIMEOUT_MILLIS);
            closed.set(true);
            wasStarted = started;
            executor.shutdown();
        }
        if (!wasStarted) {
            int abandoned = pendingLocations.size();
            if (abandoned > 0) {
                log.warn("Shut down segment deleter before start with %d acknowledged segments still queued", abandoned);
            }
            return;
        }

        boolean terminated = awaitTermination(shutdownDeadlineNanos);
        if (!terminated) {
            executor.shutdownNow();
        }
        int abandoned = pendingLocations.size() + inFlightSegments.get();
        if (!terminated || abandoned > 0) {
            log.warn("Segment deleter shutdown incomplete (terminated: %s, abandoned segments: %d)", terminated, abandoned);
        }
    }

    private boolean awaitTermination(long deadlineNanos)
    {
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            return executor.isTerminated();
        }
        try {
            return executor.awaitTermination(remainingNanos, NANOSECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return executor.isTerminated();
        }
    }

    @Managed
    public long getDroppedCount()
    {
        return droppedCount.get();
    }

    @Managed
    public long getDeletedCount()
    {
        return deletedCount.get();
    }

    @Managed
    public long getFailedBatchCount()
    {
        return failedBatchCount.get();
    }
}
