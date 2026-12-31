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
package io.trino.client.spooling;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.io.ByteStreams;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.airlift.units.DataSize;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Downloads the segments that follow the one being read, in the order they are read in.
 * Not thread-safe: {@link SegmentsIterator} calls it under its lock.
 */
final class SegmentPrefetcher
{
    // These limits are estimates, and none of them was tuned by measurement. The memory budget holds two segments
    // of the server's default maximum size of 16 MB, or less on a small heap. A result set may reserve half of it
    // for the segments that wait to be read, so six are prefetched at once only when they are under 2.7 MB each,
    // and larger ones are limited by the memory. The executor has enough threads for one result set on any machine,
    // and at most as many as the JDBC driver keeps idle connections.
    private static final int MAX_CONCURRENT_PREFETCHES = 6;
    private static final DataSize MAX_PREFETCH_MEMORY = DataSize.of(32, MEGABYTE);
    private static final int MIN_EXECUTOR_THREADS = 8;
    private static final int MAX_EXECUTOR_THREADS = 32;
    private static final ExecutorService EXECUTOR = createExecutor();
    // What every prefetcher in the JVM has reserved
    private static final AtomicLong RESERVED_BYTES = new AtomicLong();

    private final SegmentLoader loader;
    private final int maxConcurrentPrefetches;
    private final long maxMemoryBytes;
    private final AtomicLong sharedReservedBytes;
    private final AtomicLong reservedBytes = new AtomicLong();
    private final Deque<PrefetchTask> tasks = new ArrayDeque<>();

    public SegmentPrefetcher(SegmentLoader loader)
    {
        this(loader, MAX_CONCURRENT_PREFETCHES, defaultMaxMemoryBytes(), RESERVED_BYTES);
    }

    @VisibleForTesting
    SegmentPrefetcher(SegmentLoader loader, int maxConcurrentPrefetches, long maxMemoryBytes, AtomicLong sharedReservedBytes)
    {
        checkArgument(maxConcurrentPrefetches >= 0, "maxConcurrentPrefetches must be non-negative: %s", maxConcurrentPrefetches);
        checkArgument(maxMemoryBytes >= 0, "maxMemoryBytes must be non-negative: %s", maxMemoryBytes);
        this.loader = requireNonNull(loader, "loader is null");
        this.maxConcurrentPrefetches = maxConcurrentPrefetches;
        this.maxMemoryBytes = maxMemoryBytes;
        this.sharedReservedBytes = requireNonNull(sharedReservedBytes, "sharedReservedBytes is null");
    }

    @VisibleForTesting
    static long defaultMaxMemoryBytes()
    {
        return min(MAX_PREFETCH_MEMORY.toBytes(), Runtime.getRuntime().maxMemory() / 8);
    }

    /**
     * Starts downloading segments from the front of {@code remainingSegments}, and removes them from it.
     */
    public void fill(Deque<Segment> remainingSegments)
    {
        while (tasks.size() < maxConcurrentPrefetches && remainingSegments.peekFirst() instanceof SpooledSegment) {
            SpooledSegment segment = (SpooledSegment) remainingSegments.peekFirst();
            // Memory is reserved by the declared size, so a segment without one is downloaded on demand
            int size = segment.getMetadata().getOptional(SEGMENT_SIZE, Integer.class).orElse(0);
            if (size <= 0 || !tryReserve(size)) {
                return;
            }
            remainingSegments.removeFirst();
            PrefetchTask task = new PrefetchTask(segment, size);
            tasks.addLast(task);
            EXECUTOR.execute(task::run);
        }
    }

    /**
     * Returns the next segment to read when it is being prefetched.
     */
    @Nullable
    public PrefetchTask poll()
    {
        PrefetchTask task = tasks.pollFirst();
        if (task != null) {
            // Like a segment downloaded on demand, the one being read is not counted
            task.release();
        }
        return task;
    }

    private boolean tryReserve(long bytes)
    {
        // A result set that is not being read keeps what it has prefetched,
        // so it may reserve half of the shared budget at most, or a single segment
        long reserved = reservedBytes.get();
        if (reserved > 0 && reserved + bytes > maxMemoryBytes / 2) {
            return false;
        }
        while (true) {
            long shared = sharedReservedBytes.get();
            if (shared + bytes > maxMemoryBytes) {
                return false;
            }
            if (sharedReservedBytes.compareAndSet(shared, shared + bytes)) {
                reservedBytes.addAndGet(bytes);
                return true;
            }
        }
    }

    private static ExecutorService createExecutor()
    {
        int threads = min(MAX_EXECUTOR_THREADS, max(MIN_EXECUTOR_THREADS, Runtime.getRuntime().availableProcessors() * 2));
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                threads,
                threads,
                60,
                SECONDS,
                new LinkedBlockingQueue<>(),
                new ThreadFactoryBuilder()
                        .setNameFormat("trino-segment-prefetch-%s")
                        .setDaemon(true)
                        .build());
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    @Override
    public String toString()
    {
        return tasks.toString();
    }

    /**
     * A segment downloaded into memory ahead of being read. Its memory is reserved while it waits to be read.
     */
    final class PrefetchTask
    {
        private final SpooledSegment segment;
        private final int size;
        private final AtomicBoolean started = new AtomicBoolean();
        private final AtomicBoolean released = new AtomicBoolean();
        private final LoadCancellation cancellation = new LoadCancellation();
        private final CompletableFuture<Void> downloaded = new CompletableFuture<>();
        // Handed over once, so that the segment is not kept in memory by the task after it was read
        @Nullable
        private volatile byte[] bytes;
        @Nullable
        private volatile IOException failure;

        private PrefetchTask(SpooledSegment segment, int size)
        {
            this.segment = requireNonNull(segment, "segment is null");
            this.size = size;
        }

        public SpooledSegment segment()
        {
            return segment;
        }

        // Runs on the executor, or on the thread that waits for the segment when that comes first
        private void run()
        {
            if (downloaded.isDone() || !started.compareAndSet(false, true)) {
                return;
            }
            try {
                byte[] bytes;
                int read;
                boolean longer;
                try (InputStream stream = loader.load(segment, cancellation::onLoad)) {
                    bytes = new byte[size];
                    read = ByteStreams.read(stream, bytes, 0, size);
                    longer = read == size && stream.read() != -1;
                }
                catch (IOException e) {
                    // Unlike a segment of another size, this may be a fault of the storage or the network that passes
                    failure = e;
                    throw e;
                }
                if (read != size || longer) {
                    throw new IOException(format("Expected segment size %s bytes, got %s", size, longer ? "more" : read));
                }
                this.bytes = bytes;
                if (!downloaded.complete(null)) {
                    this.bytes = null;
                }
            }
            catch (Throwable t) {
                downloaded.completeExceptionally(t);
            }
        }

        /**
         * The storage or network failure of a download that is over, if any. It may be much older than the
         * request for the segment, and the fault behind it gone, so the caller downloads the segment on demand.
         */
        @Nullable
        public IOException failure()
        {
            return failure;
        }

        /**
         * Waits for the segment. One that the shared executor has not started on yet is downloaded
         * by the calling thread, so that result sets with slow downloads cannot hold up the others.
         */
        public byte[] await()
                throws IOException
        {
            run();
            try {
                downloaded.get();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                InterruptedIOException interrupted = new InterruptedIOException("Interrupted while waiting for segment download");
                interrupted.initCause(e);
                throw interrupted;
            }
            catch (CancellationException e) {
                throw new IOException("Segment download was cancelled", e);
            }
            catch (ExecutionException e) {
                throwIfInstanceOf(e.getCause(), IOException.class);
                throwIfUnchecked(e.getCause());
                throw new IOException("Could not download segment", e.getCause());
            }
            byte[] bytes = this.bytes;
            this.bytes = null;
            if (bytes == null) {
                throw new IOException("Segment download was cancelled");
            }
            return bytes;
        }

        /**
         * Aborts the download when it is still running, and releases the memory reserved for the segment.
         * May be called from any thread, and more than once.
         */
        public void cancel()
        {
            downloaded.cancel(false);
            bytes = null;
            try {
                cancellation.cancel();
            }
            finally {
                release();
            }
        }

        private void release()
        {
            if (released.compareAndSet(false, true)) {
                reservedBytes.addAndGet(-size);
                sharedReservedBytes.addAndGet(-size);
            }
        }

        @Override
        public String toString()
        {
            return "PrefetchTask{segment=" + segment + "}";
        }
    }
}
