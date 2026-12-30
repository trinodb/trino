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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.parquet.AbstractParquetDataSource;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetPrefetchLimiter;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.spi.StorageReads;
import io.trino.spi.metrics.Metrics;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static java.lang.Math.toIntExact;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A data source whose prefetches block until the test unblocks them, while the other reads do not block.
 */
public class BlockingParquetDataSource
        extends AbstractParquetDataSource
{
    private final Slice input;
    private final AtomicInteger prefetchCount;
    // Whether the prefetches report that they read from storage
    private final boolean remote;
    private final AtomicInteger runningPrefetches = new AtomicInteger();
    private final BlockingQueue<DiskRange> startedPrefetches = new LinkedBlockingQueue<>();
    private final CountDownLatch unblocked = new CountDownLatch(1);
    private volatile IOException failure;
    private final List<DiskRange> directReads = new ArrayList<>();

    public BlockingParquetDataSource(Slice input, ParquetReaderOptions options)
    {
        this(input, options, Integer.MAX_VALUE);
    }

    public BlockingParquetDataSource(Slice input, ParquetReaderOptions options, int maxRunningPrefetches)
    {
        this(input, options, maxRunningPrefetches, false, new AtomicInteger());
    }

    public BlockingParquetDataSource(Slice input, ParquetReaderOptions options, boolean remote)
    {
        this(input, options, Integer.MAX_VALUE, remote, new AtomicInteger());
    }

    private BlockingParquetDataSource(Slice input, ParquetReaderOptions options, int maxRunningPrefetches, boolean remote, AtomicInteger prefetchCount)
    {
        super(new ParquetDataSourceId(UUID.randomUUID().toString()),
                input.length(),
                options,
                Optional.of(new ParquetPrefetchLimiter(
                        prefetch -> {
                            prefetchCount.incrementAndGet();
                            Thread.startVirtualThread(prefetch);
                        },
                        maxRunningPrefetches)));
        this.input = requireNonNull(input, "input is null");
        this.remote = remote;
        this.prefetchCount = requireNonNull(prefetchCount, "prefetchCount is null");
    }

    @Override
    protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
    {
        directReads.add(new DiskRange(position, bufferLength));
        input.getBytes(toIntExact(position), buffer, bufferOffset, bufferLength);
    }

    @Override
    protected Metrics readPrefetched(long position, byte[] buffer)
            throws IOException
    {
        runningPrefetches.incrementAndGet();
        try {
            startedPrefetches.add(new DiskRange(position, buffer.length));
            try (StorageReads.Read _ = remote ? StorageReads.start(buffer.length) : StorageReads.UNOBSERVED) {
                unblocked.await();
            }
            if (failure != null) {
                throw failure;
            }
            input.getBytes(toIntExact(position), buffer);
            return Metrics.EMPTY;
        }
        catch (InterruptedException _) {
            throw new InterruptedIOException("interrupted");
        }
        finally {
            runningPrefetches.decrementAndGet();
        }
    }

    public void unblockPrefetches()
    {
        unblocked.countDown();
    }

    public void failPrefetches(IOException failure)
    {
        this.failure = requireNonNull(failure, "failure is null");
        unblocked.countDown();
    }

    /**
     * Waits until the given number of prefetches are being read, not counting those returned before. Returns their ranges in file order.
     */
    public List<DiskRange> awaitStartedPrefetches(int count)
            throws InterruptedException
    {
        List<DiskRange> ranges = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            DiskRange range = startedPrefetches.poll(30, SECONDS);
            assertThat(range).describedAs("prefetch %s of %s", i + 1, count).isNotNull();
            ranges.add(range);
        }
        ranges.sort(comparingLong(DiskRange::offset));
        return ranges;
    }

    /**
     * Returns the number of prefetches requested so far, including those that did not start reading yet
     */
    public int getPrefetchCount()
    {
        return prefetchCount.get();
    }

    public int getRunningPrefetches()
    {
        return runningPrefetches.get();
    }

    /**
     * Returns the ranges that were not prefetched, in the order they were read
     */
    public List<DiskRange> getDirectReads()
    {
        return ImmutableList.copyOf(directReads);
    }
}
