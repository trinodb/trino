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

import com.google.common.collect.ImmutableListMultimap;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSource.RangeMergeOptions;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;

/**
 * Reads pruning ranges in file order. When prefetching is enabled, overlaps reads
 * that could not be merged, up to the lookahead limit.
 */
public final class PruningPrefetcher
{
    private static final int MAX_PREFETCH_LOOKAHEAD = 16;

    private final List<ChunkedInputStream> streams;
    private final ArrayDeque<Integer> inFlightIndices = new ArrayDeque<>(MAX_PREFETCH_LOOKAHEAD);
    private int nextIndex;

    private PruningPrefetcher(List<ChunkedInputStream> streams)
    {
        this.streams = requireNonNull(streams, "streams is null");
    }

    /**
     * Sorts {@code entries} by file offset, plans a bounded coalesced read, and streams each entry in order
     * with bounded lookahead prefetching, closing every stream as it is consumed and on any error.
     */
    public static <T> void readInOrder(
            ParquetDataSource dataSource,
            List<T> entries,
            Function<T, DiskRange> rangeExtractor,
            AggregatedMemoryContext memoryContext,
            RangeMergeOptions mergeOptions,
            StreamConsumer<T> consumer)
            throws IOException
    {
        if (entries.isEmpty()) {
            return;
        }
        entries.sort(comparingLong(entry -> rangeExtractor.apply(entry).offset()));
        ImmutableListMultimap.Builder<T, DiskRange> ranges = ImmutableListMultimap.builder();
        for (T entry : entries) {
            ranges.put(entry, rangeExtractor.apply(entry));
        }
        Map<T, ChunkedInputStream> streams = dataSource.planRead(ranges.build(), memoryContext, mergeOptions);
        try {
            PruningPrefetcher prefetcher = create(dataSource, entries, streams);
            for (int i = 0; i < entries.size(); i++) {
                T entry = entries.get(i);
                ChunkedInputStream stream;
                if (prefetcher == null) {
                    stream = requireNonNull(streams.get(entry), "stream is null");
                }
                else {
                    prefetcher.prefetchAhead(i);
                    stream = prefetcher.streams.get(i);
                }
                try {
                    consumer.accept(entry, stream);
                }
                finally {
                    stream.close();
                }
            }
        }
        finally {
            streams.values().forEach(ChunkedInputStream::close);
        }
    }

    @Nullable
    static <T> PruningPrefetcher create(
            ParquetDataSource dataSource,
            List<T> orderedReads,
            Map<T, ChunkedInputStream> streams)
    {
        if (!dataSource.isPrefetchEnabled() || orderedReads.size() <= 1) {
            return null;
        }
        List<ChunkedInputStream> orderedStreams = new ArrayList<>(orderedReads.size());
        for (T entry : orderedReads) {
            orderedStreams.add(requireNonNull(streams.get(entry), "stream is null"));
        }
        return new PruningPrefetcher(orderedStreams);
    }

    void prefetchAhead(int currentIndex)
    {
        while (!inFlightIndices.isEmpty() && inFlightIndices.peekFirst() <= currentIndex) {
            inFlightIndices.pollFirst();
        }
        long currentReadOffset = streams.get(currentIndex).firstChunkReadOffset();
        if (nextIndex <= currentIndex) {
            nextIndex = currentIndex + 1;
        }
        while (nextIndex < streams.size() && inFlightIndices.size() < MAX_PREFETCH_LOOKAHEAD) {
            ChunkedInputStream upcoming = streams.get(nextIndex);
            if (upcoming.firstChunkReadOffset() == currentReadOffset || upcoming.isFirstChunkReadStarted()) {
                nextIndex++;
                continue;
            }
            if (!upcoming.prefetchFirstChunk(true)) {
                // Prefetcher memory budget or concurrency limiter is full; retry after consuming current entry
                break;
            }
            inFlightIndices.addLast(nextIndex);
            nextIndex++;
        }
    }

    @FunctionalInterface
    public interface StreamConsumer<T>
    {
        void accept(T entry, ChunkedInputStream stream)
                throws IOException;
    }
}
