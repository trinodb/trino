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
package io.trino.parquet;

import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.Duration;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.StorageReads;
import io.trino.spi.metrics.Metrics;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.trino.parquet.AbstractParquetDataSource.PREFETCHED_BYTES;
import static io.trino.parquet.AbstractParquetDataSource.PREFETCHED_BYTES_UNUSED;
import static io.trino.parquet.AbstractParquetDataSource.PREFETCH_WAIT_TIME;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Reads ranges of a data source on other threads, before the driver thread needs them.
 * <p>
 * Only {@link Prefetch#run()} runs on another thread, and it touches nothing but its own prefetch. Everything else,
 * including the memory accounting, runs on the driver thread.
 */
final class ParquetPrefetcher
{
    private final ParquetPrefetchLimiter limiter;
    private final long maxUnusedBytes;
    private final RangeReader rangeReader;

    // Prefetches holding a memory charge that the driver did not take over yet
    private final Set<Prefetch> prefetches = new LinkedHashSet<>();
    // Bytes read or being read, which the driver neither used nor abandoned yet
    private long unusedBytes;
    private boolean stopped;

    private long prefetchedBytes;
    private long prefetchedBytesUnused;
    private long waitNanos;
    private Metrics inputMetrics = Metrics.EMPTY;

    public ParquetPrefetcher(ParquetPrefetchLimiter limiter, long maxUnusedBytes, RangeReader rangeReader)
    {
        this.limiter = requireNonNull(limiter, "limiter is null");
        this.maxUnusedBytes = maxUnusedBytes;
        this.rangeReader = requireNonNull(rangeReader, "rangeReader is null");
    }

    /**
     * Starts reading the range, and charges it to the given memory context until it is released here, or by the caller once
     * {@link #finish} returned the data.
     *
     * @param soon whether the range is expected to be needed soon. Other ranges use at most half of the space, as they keep it for long.
     * @return null if the range is not prefetched
     */
    @Nullable
    public Prefetch tryStart(DiskRange range, LocalMemoryContext memoryUsage, boolean soon)
    {
        releaseAbandoned();

        int length = toIntExact(range.length());
        if (stopped || unusedBytes + length > (soon ? maxUnusedBytes : maxUnusedBytes / 2) || !limiter.tryAcquire()) {
            return null;
        }

        Prefetch prefetch = new Prefetch(range.offset(), length, memoryUsage);
        boolean started = false;
        try {
            try {
                memoryUsage.setBytes(length);
            }
            catch (RuntimeException _) {
                // The scan does not need this memory, so it goes on without prefetching
                stopped = true;
                return null;
            }
            limiter.execute(prefetch);
            started = true;
        }
        catch (RejectedExecutionException _) {
            return null;
        }
        finally {
            if (!started) {
                limiter.release();
                memoryUsage.setBytes(0);
            }
        }
        unusedBytes += length;
        prefetches.add(prefetch);
        return prefetch;
    }

    /**
     * Waits for the read to end. An interrupted wait leaves the prefetch as it was.
     */
    public void await(Prefetch prefetch)
            throws InterruptedIOException
    {
        if (prefetch.isEnded()) {
            return;
        }
        long start = System.nanoTime();
        try {
            // The data may come from a local cache, which is not worth reporting
            prefetch.storageReadStartedOrEnded.await();
            if (!prefetch.isEnded()) {
                try (StorageReads.Read _ = StorageReads.start(prefetch.length)) {
                    prefetch.ended.await();
                }
            }
        }
        catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while waiting for a prefetch");
        }
        finally {
            waitNanos += System.nanoTime() - start;
        }
    }

    /**
     * Returns the data of an ended prefetch, whose memory charge is then released by the caller. If the read failed, releases the charge and
     * throws the failure.
     */
    public Slice finish(Prefetch prefetch)
            throws IOException
    {
        checkState(prefetch.isEnded(), "Prefetch is still running");
        checkState(prefetches.remove(prefetch), "Prefetch was already released");
        unusedBytes -= prefetch.length;
        record(prefetch);
        if (prefetch.failure != null) {
            prefetch.memoryUsage.setBytes(0);
            throwIfInstanceOf(prefetch.failure, IOException.class);
            throwIfUnchecked(prefetch.failure);
            throw new IOException(prefetch.failure);
        }
        return Slices.wrappedBuffer(prefetch.data);
    }

    /**
     * Interrupts a prefetch that is not needed anymore, without waiting for it. The memory charge is released once the read has ended.
     */
    public void abandon(Prefetch prefetch)
    {
        if (prefetch.released) {
            return;
        }
        unusedBytes -= prefetch.length;
        prefetch.abandoned = true;
        prefetch.cancel();
        releaseAbandoned();
    }

    /**
     * Releases the memory of the abandoned prefetches whose reads have ended.
     */
    public void releaseAbandoned()
    {
        Iterator<Prefetch> iterator = prefetches.iterator();
        while (iterator.hasNext()) {
            Prefetch prefetch = iterator.next();
            if (prefetch.abandoned && prefetch.isEnded()) {
                iterator.remove();
                releaseUnused(prefetch);
            }
        }
    }

    /**
     * Interrupts all the prefetches, and returns once their reads have ended and their memory is released. Nothing is prefetched after that.
     * The ranges which are still needed have to be read again.
     *
     * @return whether there was any memory to release
     */
    public boolean releaseAll()
    {
        stopped = true;
        if (prefetches.isEmpty()) {
            return false;
        }
        long start = System.nanoTime();
        prefetches.forEach(Prefetch::cancel);
        prefetches.forEach(prefetch -> awaitUninterruptibly(prefetch.ended));
        waitNanos += System.nanoTime() - start;
        prefetches.forEach(this::releaseUnused);
        prefetches.clear();
        unusedBytes = 0;
        return true;
    }

    public long getReadBytes()
    {
        recordEnded();
        return prefetchedBytes;
    }

    public long getWaitNanos()
    {
        return waitNanos;
    }

    public Metrics getMetrics()
    {
        recordEnded();
        return new Metrics(ImmutableMap.of(
                PREFETCHED_BYTES, new LongCount(prefetchedBytes),
                PREFETCHED_BYTES_UNUSED, new LongCount(prefetchedBytesUnused),
                PREFETCH_WAIT_TIME, new DurationTiming(new Duration(waitNanos, NANOSECONDS))))
                .mergeWith(inputMetrics);
    }

    private void releaseUnused(Prefetch prefetch)
    {
        prefetch.released = true;
        record(prefetch);
        if (prefetch.data != null) {
            prefetchedBytesUnused += prefetch.length;
            // The reader of the range may keep the prefetch for longer than the memory is charged
            prefetch.data = null;
        }
        prefetch.memoryUsage.setBytes(0);
    }

    private void recordEnded()
    {
        for (Prefetch prefetch : prefetches) {
            if (prefetch.isEnded()) {
                record(prefetch);
            }
        }
    }

    private void record(Prefetch prefetch)
    {
        if (prefetch.recorded) {
            return;
        }
        prefetch.recorded = true;
        if (prefetch.data != null) {
            prefetchedBytes += prefetch.length;
            inputMetrics = inputMetrics.mergeWith(prefetch.inputMetrics);
        }
    }

    interface RangeReader
    {
        /**
         * Fills the buffer from the given position. Called from other threads, for several ranges at the same time.
         *
         * @return the metrics of the read
         */
        Metrics read(long position, byte[] buffer)
                throws IOException;
    }

    final class Prefetch
            implements Runnable
    {
        private final long position;
        private final int length;
        private final LocalMemoryContext memoryUsage;

        // Only used by the driver thread
        private boolean abandoned;
        private boolean released;
        private boolean recorded;

        // Set by the reading thread, and only used by the driver thread once the read has ended
        private byte[] data;
        private Metrics inputMetrics;
        private Throwable failure;
        private final CountDownLatch storageReadStartedOrEnded = new CountDownLatch(1);
        private final CountDownLatch ended = new CountDownLatch(1);

        // Guarded by this
        private boolean canceled;
        private Thread thread;

        private Prefetch(long position, int length, LocalMemoryContext memoryUsage)
        {
            this.position = position;
            this.length = length;
            this.memoryUsage = requireNonNull(memoryUsage, "memoryUsage is null");
        }

        @Override
        public void run()
        {
            StorageReads.runWithListener(this::storageReadStarted, this::readAndEnd);
        }

        private StorageReads.Read storageReadStarted(long bytes)
        {
            storageReadStartedOrEnded.countDown();
            return StorageReads.UNOBSERVED;
        }

        private void readAndEnd()
        {
            try {
                if (tryBegin()) {
                    read();
                }
            }
            catch (Throwable e) {
                failure = e;
            }
            finally {
                limiter.release();
                ended.countDown();
                storageReadStartedOrEnded.countDown();
            }
        }

        private void read()
                throws IOException
        {
            try {
                byte[] buffer = new byte[length];
                inputMetrics = rangeReader.read(position, buffer);
                data = buffer;
            }
            finally {
                // The thread is not interrupted past this point, as it may go on to other work
                synchronized (this) {
                    thread = null;
                }
            }
        }

        /**
         * Returns whether the prefetcher released the memory and the data of the prefetch, so that the range has to be read again if it is needed
         */
        public boolean isReleased()
        {
            return released;
        }

        private synchronized boolean tryBegin()
        {
            if (canceled) {
                return false;
            }
            thread = Thread.currentThread();
            return true;
        }

        private synchronized void cancel()
        {
            canceled = true;
            if (thread != null) {
                thread.interrupt();
            }
        }

        private boolean isEnded()
        {
            return ended.getCount() == 0;
        }
    }
}
