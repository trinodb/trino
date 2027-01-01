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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.ParquetPrefetcher.Prefetch;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.spi.metrics.Metrics;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Lists.transform;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;

public abstract class AbstractParquetDataSource
        implements ParquetDataSource
{
    public static final String PREFETCHED_BYTES = "ParquetPrefetchedBytes";
    public static final String PREFETCHED_BYTES_UNUSED = "ParquetPrefetchedBytesUnused";
    public static final String PREFETCH_WAIT_TIME = "ParquetPrefetchWaitTime";

    private final ParquetDataSourceId id;
    private final long estimatedSize;
    private final ParquetReaderOptions options;
    // Null when nothing is prefetched
    @Nullable
    private final ParquetPrefetcher prefetcher;
    private long readTimeNanos;
    private long readBytes;

    protected AbstractParquetDataSource(ParquetDataSourceId id, long estimatedSize, ParquetReaderOptions options)
    {
        this(id, estimatedSize, options, Optional.empty());
    }

    /**
     * Prefetches the planned ranges if there is a limiter and the options enable it. A subclass passing a limiter implements {@link #readPrefetched},
     * and calls {@link #close()} and {@link #getMetrics()} of this class when it overrides them.
     */
    protected AbstractParquetDataSource(ParquetDataSourceId id, long estimatedSize, ParquetReaderOptions options, Optional<ParquetPrefetchLimiter> prefetchLimiter)
    {
        this.id = requireNonNull(id, "id is null");
        this.estimatedSize = estimatedSize;
        this.options = requireNonNull(options, "options is null");
        this.prefetcher = prefetchLimiter
                .filter(_ -> options.isPrefetchEnabled())
                .map(limiter -> new ParquetPrefetcher(limiter, options.getMaxPrefetchSize().toBytes(), this::readPrefetched))
                .orElse(null);
    }

    protected Slice readTailInternal(int length)
            throws IOException
    {
        int readSize = toIntExact(min(estimatedSize, length));
        return readFully(estimatedSize - readSize, readSize);
    }

    protected abstract void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
            throws IOException;

    /**
     * Fills the buffer from the given position. Called from other threads while this data source is reading, so it must not use
     * the input or the state of this data source. An interrupt has to end the read, as closing the data source waits for it.
     *
     * @return the metrics of the input used for the read
     */
    protected Metrics readPrefetched(long position, byte[] buffer)
            throws IOException
    {
        throw new UnsupportedOperationException("Prefetch is not supported by " + getClass().getName());
    }

    @Override
    public final void reserveReadMemory(AggregatedMemoryContext context, LocalMemoryContext memory, long bytes)
    {
        try {
            memory.setBytes(bytes);
        }
        catch (RuntimeException e) {
            // A scan can proceed without the prefetches. Fail only if the required buffer still does not fit.
            if (prefetcher == null || !prefetcher.releaseAll()) {
                throw e;
            }
            memory.setBytes(bytes);
        }
        context.waitForMemory();
    }

    @Override
    public final boolean isPrefetchEnabled()
    {
        return prefetcher != null;
    }

    @Override
    public ParquetDataSourceId getId()
    {
        return id;
    }

    @Override
    public final long getReadBytes()
    {
        if (prefetcher != null) {
            return readBytes + prefetcher.getReadBytes();
        }
        return readBytes;
    }

    @Override
    public final long getReadTimeNanos()
    {
        if (prefetcher != null) {
            return readTimeNanos + prefetcher.getWaitNanos();
        }
        return readTimeNanos;
    }

    @Override
    public final long getEstimatedSize()
    {
        return estimatedSize;
    }

    /**
     * Returns the metrics of the prefetches
     */
    @Override
    public Metrics getMetrics()
    {
        if (prefetcher != null) {
            return prefetcher.getMetrics();
        }
        return Metrics.EMPTY;
    }

    /**
     * Ends the prefetches and releases their memory
     */
    @Override
    public void close()
            throws IOException
    {
        if (prefetcher != null) {
            prefetcher.releaseAll();
        }
    }

    @Override
    public Slice readTail(int length)
            throws IOException
    {
        long start = System.nanoTime();

        Slice tailSlice = readTailInternal(length);

        readTimeNanos += System.nanoTime() - start;
        readBytes += tailSlice.length();

        return tailSlice;
    }

    @Override
    public final Slice readFully(long position, int length)
            throws IOException
    {
        byte[] buffer = new byte[length];
        readFully(position, buffer, 0, length);
        return Slices.wrappedBuffer(buffer);
    }

    private void readFully(long position, byte[] buffer, int bufferOffset, int bufferLength)
            throws IOException
    {
        long start = System.nanoTime();

        readInternal(position, buffer, bufferOffset, bufferLength);

        readTimeNanos += System.nanoTime() - start;
        readBytes += bufferLength;
    }

    @Override
    public final <K> Map<K, ChunkedInputStream> planRead(
            ListMultimap<K, DiskRange> diskRanges,
            AggregatedMemoryContext memoryContext,
            RangeMergeOptions mergeOptions)
    {
        requireNonNull(diskRanges, "diskRanges is null");
        requireNonNull(mergeOptions, "mergeOptions is null");

        if (diskRanges.isEmpty()) {
            return ImmutableMap.of();
        }

        return planChunksRead(diskRanges, memoryContext, mergeOptions).asMap()
                .entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> new ChunkedInputStream(entry.getValue(), isPrefetchEnabled())));
    }

    @VisibleForTesting
    public <K> ListMultimap<K, ChunkReader> planChunksRead(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext)
    {
        return planChunksRead(diskRanges, memoryContext, RangeMergeOptions.readerLimits());
    }

    private <K> ListMultimap<K, ChunkReader> planChunksRead(
            ListMultimap<K, DiskRange> diskRanges,
            AggregatedMemoryContext memoryContext,
            RangeMergeOptions mergeOptions)
    {
        checkArgument(!diskRanges.isEmpty(), "diskRanges is empty");

        //
        // Note: this code does not use the stream APIs to avoid any extra object allocation
        //

        // split disk ranges into "big" and "small"
        ImmutableListMultimap.Builder<K, DiskRange> smallRangesBuilder = ImmutableListMultimap.builder();
        ImmutableListMultimap.Builder<K, DiskRange> largeRangesBuilder = ImmutableListMultimap.builder();
        for (Entry<K, DiskRange> entry : diskRanges.entries()) {
            if (entry.getValue().length() <= options.getMaxBufferSize().toBytes()) {
                smallRangesBuilder.put(entry);
            }
            else {
                largeRangesBuilder.putAll(entry.getKey(), splitLargeRange(entry.getValue()));
            }
        }
        ListMultimap<K, DiskRange> smallRanges = smallRangesBuilder.build();
        ListMultimap<K, DiskRange> largeRanges = largeRangesBuilder.build();

        // read ranges
        ImmutableListMultimap.Builder<K, ChunkReader> slices = ImmutableListMultimap.builder();
        slices.putAll(readSmallDiskRanges(smallRanges, memoryContext, mergeOptions));
        slices.putAll(readLargeDiskRanges(largeRanges, memoryContext));
        // Re-order ChunkReaders by their DiskRange offsets as ParquetColumnChunkIterator expects
        // the input slices to be in the order that they're present in the file
        slices.orderValuesBy(comparingLong(ChunkReader::getDiskOffset));

        return slices.build();
    }

    private List<DiskRange> splitLargeRange(DiskRange range)
    {
        int maxBufferSizeBytes = toIntExact(options.getMaxBufferSize().toBytes());
        checkArgument(maxBufferSizeBytes > 0, "maxBufferSize must by larger than zero but is %s bytes", maxBufferSizeBytes);
        ImmutableList.Builder<DiskRange> ranges = ImmutableList.builder();
        long endOffset = range.offset() + range.length();
        long offset = range.offset();
        while (offset + maxBufferSizeBytes < endOffset) {
            ranges.add(new DiskRange(offset, maxBufferSizeBytes));
            offset += maxBufferSizeBytes;
        }

        long lengthLeft = endOffset - offset;
        if (lengthLeft > 0) {
            ranges.add(new DiskRange(offset, toIntExact(lengthLeft)));
        }

        return ranges.build();
    }

    private <K> ListMultimap<K, ChunkReader> readSmallDiskRanges(
            ListMultimap<K, DiskRange> diskRanges,
            AggregatedMemoryContext memoryContext,
            RangeMergeOptions mergeOptions)
    {
        if (diskRanges.isEmpty()) {
            return ImmutableListMultimap.of();
        }

        // Preserve the request order for ranges with the same offset and key.
        List<Entry<K, DiskRange>> sortedEntries = new ArrayList<>(diskRanges.entries());
        sortedEntries.sort(comparingLong(entry -> entry.getValue().offset()));
        List<DiskRange> mergedRanges = mergeSortedRanges(
                transform(sortedEntries, Entry::getValue),
                options.getMaxMergeDistance(),
                options.getMaxBufferSize(),
                mergeOptions);

        ImmutableListMultimap.Builder<K, ChunkReader> slices = ImmutableListMultimap.builder();
        int entryIndex = 0;
        for (DiskRange mergedRange : mergedRanges) {
            ReferenceCountedReader mergedRangeLoader = new ReferenceCountedReader(mergedRange, memoryContext);

            while (entryIndex < sortedEntries.size() && mergedRange.contains(sortedEntries.get(entryIndex).getValue())) {
                Entry<K, DiskRange> diskRangeEntry = sortedEntries.get(entryIndex);
                DiskRange diskRange = diskRangeEntry.getValue();
                entryIndex++;
                mergedRangeLoader.addReference();

                slices.put(diskRangeEntry.getKey(), new ChunkReader()
                {
                    @Override
                    public long getDiskOffset()
                    {
                        return diskRange.offset();
                    }

                    @Override
                    public long getReadOffset()
                    {
                        return mergedRange.offset();
                    }

                    @Override
                    public void prefetch(boolean soon)
                    {
                        mergedRangeLoader.prefetch(soon);
                    }

                    @Override
                    public boolean isReadStarted()
                    {
                        return mergedRangeLoader.isReadStarted();
                    }

                    @Override
                    public Slice read()
                            throws IOException
                    {
                        int offset = toIntExact(diskRange.offset() - mergedRange.offset());
                        return mergedRangeLoader.read().slice(offset, toIntExact(diskRange.length()));
                    }

                    @Override
                    public void free()
                    {
                        mergedRangeLoader.free();
                    }
                });
            }

            mergedRangeLoader.free();
        }
        verify(entryIndex == sortedEntries.size(), "Unassigned disk ranges remaining: %s of %s", sortedEntries.size() - entryIndex, sortedEntries.size());

        ListMultimap<K, ChunkReader> sliceStreams = slices.build();
        verify(sliceStreams.keySet().equals(diskRanges.keySet()));
        return sliceStreams;
    }

    private <K> ListMultimap<K, ChunkReader> readLargeDiskRanges(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext)
    {
        if (diskRanges.isEmpty()) {
            return ImmutableListMultimap.of();
        }

        ImmutableListMultimap.Builder<K, ChunkReader> slices = ImmutableListMultimap.builder();
        for (Entry<K, DiskRange> entry : diskRanges.entries()) {
            slices.put(entry.getKey(), new ReferenceCountedReader(entry.getValue(), memoryContext));
        }
        return slices.build();
    }

    public static List<DiskRange> mergeDiskRanges(
            Collection<DiskRange> diskRanges,
            DataSize maxMergeDistance,
            DataSize maxReadSize,
            RangeMergeOptions mergeOptions)
    {
        requireNonNull(diskRanges, "diskRanges is null");
        requireNonNull(maxMergeDistance, "maxMergeDistance is null");
        requireNonNull(maxReadSize, "maxReadSize is null");
        requireNonNull(mergeOptions, "mergeOptions is null");

        if (diskRanges.isEmpty()) {
            return ImmutableList.of();
        }

        List<DiskRange> ranges = new ArrayList<>(diskRanges);
        ranges.sort(comparingLong(DiskRange::offset));
        return mergeSortedRanges(ranges, maxMergeDistance, maxReadSize, mergeOptions);
    }

    private static List<DiskRange> mergeSortedRanges(List<DiskRange> ranges, DataSize maxMergeDistance, DataSize maxReadSize, RangeMergeOptions mergeOptions)
    {
        long maxReadSizeBytes = min(maxReadSize.toBytes(), mergeOptions.maxReadSize().toBytes());
        long maxMergeDistanceBytes = min(maxMergeDistance.toBytes(), mergeOptions.maxMergeDistance().toBytes());

        ImmutableList.Builder<DiskRange> result = ImmutableList.builder();
        DiskRange last = null;
        long usefulBytes = 0;
        for (int i = 0; i < ranges.size(); i++) {
            // Consider the widest range at each offset before deciding whether to bridge a gap.
            DiskRange current = ranges.get(i);
            while (i + 1 < ranges.size() && ranges.get(i + 1).offset() == current.offset()) {
                DiskRange next = ranges.get(++i);
                if (next.length() > current.length()) {
                    current = next;
                }
            }
            if (last == null) {
                last = current;
                usefulBytes = last.length();
                continue;
            }
            if (last.contains(current)) {
                continue;
            }
            long gap = max(0, current.offset() - last.end());
            long addedUsefulBytes = current.end() - max(current.offset(), last.end());
            long mergedLength = current.end() - last.offset();
            long mergedUsefulBytes = usefulBytes + addedUsefulBytes;
            if (mergedLength <= maxReadSizeBytes && gap <= maxMergeDistanceBytes &&
                    mergeOptions.bridgeGap(gap, addedUsefulBytes, mergedLength, mergedUsefulBytes)) {
                last = last.span(current);
                usefulBytes = mergedUsefulBytes;
            }
            else {
                result.add(last);
                last = current;
                usefulBytes = current.length();
            }
        }
        if (last != null) {
            result.add(last);
        }
        return result.build();
    }

    private class ReferenceCountedReader
            implements ChunkReader
    {
        // See jdk.internal.util.ArraysSupport.SOFT_MAX_ARRAY_LENGTH for an explanation
        private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;
        private final DiskRange range;
        private final AggregatedMemoryContext memoryContext;
        private final LocalMemoryContext readerMemoryUsage;
        private Slice data;
        // Null when the range is not prefetched, or the prefetched data was used
        @Nullable
        private Prefetch prefetch;
        private boolean readStarted;
        private int referenceCount = 1;

        public ReferenceCountedReader(DiskRange range, AggregatedMemoryContext memoryContext)
        {
            this.range = range;
            checkArgument(range.length() <= MAX_ARRAY_SIZE, "Cannot read range bigger than %s but got %s", MAX_ARRAY_SIZE, range);
            this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
            this.readerMemoryUsage = memoryContext.newLocalMemoryContext(ReferenceCountedReader.class.getSimpleName());
        }

        public void addReference()
        {
            checkState(referenceCount > 0, "Chunk reader is already closed");
            referenceCount++;
        }

        @Override
        public long getDiskOffset()
        {
            return range.offset();
        }

        @Override
        public void prefetch(boolean soon)
        {
            if (prefetcher == null || readStarted || referenceCount == 0) {
                return;
            }
            prefetch = prefetcher.tryStart(range, readerMemoryUsage, soon);
            readStarted = prefetch != null;
        }

        @Override
        public boolean isReadStarted()
        {
            return readStarted;
        }

        @Override
        public Slice read()
                throws IOException
        {
            checkState(referenceCount > 0, "Chunk reader is already closed");

            if (prefetch != null && prefetch.isReleased()) {
                prefetch = null;
            }
            if (prefetch != null) {
                prefetcher.await(prefetch);
                Prefetch ended = prefetch;
                prefetch = null;
                data = prefetcher.finish(ended);
            }
            if (data == null) {
                readStarted = true;
                if (prefetcher != null) {
                    prefetcher.releaseAbandoned();
                }
                // Charge the range before allocating its buffer, so a refused charge allocates nothing,
                // and let an engine that can wait grant it first
                int length = toIntExact(range.length());
                try {
                    reserveReadMemory(memoryContext, readerMemoryUsage, length);
                    data = readFully(range.offset(), length);
                }
                catch (Throwable failure) {
                    closeAllSuppress(failure, () -> readerMemoryUsage.setBytes(0));
                    throw failure;
                }
            }

            return data;
        }

        @Override
        public void free()
        {
            checkState(referenceCount > 0, "Reference count is already 0");

            referenceCount--;
            if (referenceCount == 0) {
                data = null;
                if (prefetch != null) {
                    // Releases the memory once the read has ended
                    prefetcher.abandon(prefetch);
                    prefetch = null;
                }
                else {
                    readerMemoryUsage.setBytes(0);
                }
            }
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("range", range)
                    .add("referenceCount", referenceCount)
                    .toString();
        }
    }
}
