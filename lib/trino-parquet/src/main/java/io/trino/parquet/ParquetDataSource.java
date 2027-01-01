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

import com.google.common.collect.ListMultimap;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.spi.metrics.Metrics;

import java.io.Closeable;
import java.io.IOException;
import java.util.Map;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public interface ParquetDataSource
        extends Closeable
{
    ParquetDataSourceId getId();

    long getReadBytes();

    long getReadTimeNanos();

    long getEstimatedSize();

    Slice readTail(int length)
            throws IOException;

    Slice readFully(long position, int length)
            throws IOException;

    default <K> Map<K, ChunkedInputStream> planRead(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext)
    {
        return planRead(diskRanges, memoryContext, RangeMergeOptions.readerLimits());
    }

    <K> Map<K, ChunkedInputStream> planRead(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext, RangeMergeOptions mergeOptions);

    /**
     * Reserve a required read buffer and call {@link AggregatedMemoryContext#waitForMemory()}
     * before the caller allocates it. A data source may release optional prefetches to make room.
     */
    default void reserveReadMemory(AggregatedMemoryContext context, LocalMemoryContext memory, long bytes)
    {
        memory.setBytes(bytes);
        context.waitForMemory();
    }

    /**
     * Returns whether the streams planned by this data source can read ahead of their use
     */
    default boolean isPrefetchEnabled()
    {
        return false;
    }

    default Metrics getMetrics()
    {
        return Metrics.EMPTY;
    }

    @Override
    default void close()
            throws IOException
    {}

    /**
     * Small gaps bypass the amplification check, but all merges respect the size cap,
     * the maximum merge distance and the reader's own limits. The cap does not split
     * an individual range that fits in the reader's buffer.
     */
    record RangeMergeOptions(DataSize maxMergeDistance, DataSize maxReadSize, DataSize smallGap)
    {
        private static final DataSize NO_LIMIT = DataSize.ofBytes(Long.MAX_VALUE);
        private static final RangeMergeOptions READER_LIMITS = new RangeMergeOptions(NO_LIMIT, NO_LIMIT, NO_LIMIT);

        public RangeMergeOptions
        {
            requireNonNull(maxMergeDistance, "maxMergeDistance is null");
            requireNonNull(maxReadSize, "maxReadSize is null");
            requireNonNull(smallGap, "smallGap is null");
            checkArgument(maxReadSize.toBytes() > 0, "maxReadSize must be positive");
            checkArgument(smallGap.compareTo(maxMergeDistance) <= 0, "smallGap (%s) exceeds maxMergeDistance (%s)", smallGap, maxMergeDistance);
        }

        public RangeMergeOptions(DataSize maxMergeDistance, DataSize smallGap)
        {
            this(maxMergeDistance, NO_LIMIT, smallGap);
        }

        public static RangeMergeOptions readerLimits()
        {
            return READER_LIMITS;
        }

        public boolean bridgeGap(long gap, long addedBytes, long totalBytes, long usefulBytes)
        {
            return gap <= smallGap.toBytes() || (gap <= addedBytes && totalBytes - usefulBytes <= usefulBytes);
        }
    }
}
