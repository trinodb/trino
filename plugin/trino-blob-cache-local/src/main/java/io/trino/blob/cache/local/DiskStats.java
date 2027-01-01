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

import com.google.errorprone.annotations.ThreadSafe;
import org.weakref.jmx.Managed;

import java.util.concurrent.atomic.LongAdder;

/**
 * Page maintenance of all cache directories of the node.
 */
@ThreadSafe
public class DiskStats
{
    private final LongAdder writtenPages = new LongAdder();
    private final LongAdder pageMappings = new LongAdder();
    private final LongAdder mappedReads = new LongAdder();
    private final LongAdder reusedFileChannels = new LongAdder();
    private final LongAdder duplicateWrites = new LongAdder();
    private final LongAdder declinedWrites = new LongAdder();
    private final LongAdder failedWrites = new LongAdder();
    private final LongAdder failedReads = new LongAdder();
    private final LongAdder failedDeletes = new LongAdder();
    private final LongAdder failedScans = new LongAdder();
    private final LongAdder corruptPages = new LongAdder();
    private final LongAdder expiredPages = new LongAdder();
    private final LongAdder evictedPages = new LongAdder();
    private final LongAdder evictedBytes = new LongAdder();

    @Managed
    public long getWrittenPages()
    {
        return writtenPages.sum();
    }

    /**
     * Number of mappings created, including replacements.
     */
    @Managed
    public long getPageMappings()
    {
        return pageMappings.sum();
    }

    @Managed
    public long getMappedReads()
    {
        return mappedReads.sum();
    }

    @Managed
    public long getReusedFileChannels()
    {
        return reusedFileChannels.sum();
    }

    /**
     * Pages that a concurrent read had already written, so both reads fetched them from the source.
     */
    @Managed
    public long getDuplicateWrites()
    {
        return duplicateWrites.sum();
    }

    /**
     * Pages not written because the cache directory was full.
     */
    @Managed
    public long getDeclinedWrites()
    {
        return declinedWrites.sum();
    }

    @Managed
    public long getFailedWrites()
    {
        return failedWrites.sum();
    }

    @Managed
    public long getFailedReads()
    {
        return failedReads.sum();
    }

    @Managed
    public long getFailedDeletes()
    {
        return failedDeletes.sum();
    }

    @Managed
    public long getFailedScans()
    {
        return failedScans.sum();
    }

    @Managed
    public long getCorruptPages()
    {
        return corruptPages.sum();
    }

    @Managed
    public long getExpiredPages()
    {
        return expiredPages.sum();
    }

    @Managed
    public long getEvictedPages()
    {
        return evictedPages.sum();
    }

    @Managed
    public long getEvictedBytes()
    {
        return evictedBytes.sum();
    }

    void recordWrite()
    {
        writtenPages.increment();
    }

    void recordPageMapping()
    {
        pageMappings.increment();
    }

    void recordMappedRead()
    {
        mappedReads.increment();
    }

    void recordReusedFileChannel()
    {
        reusedFileChannels.increment();
    }

    void recordDuplicateWrite()
    {
        duplicateWrites.increment();
    }

    void recordDeclinedWrite()
    {
        declinedWrites.increment();
    }

    void recordFailedWrite()
    {
        failedWrites.increment();
    }

    void recordFailedRead()
    {
        failedReads.increment();
    }

    void recordFailedDelete()
    {
        failedDeletes.increment();
    }

    void recordFailedScan()
    {
        failedScans.increment();
    }

    void recordCorruptPage()
    {
        corruptPages.increment();
    }

    void recordExpiredPage()
    {
        expiredPages.increment();
    }

    void recordEviction(long bytes)
    {
        evictedPages.increment();
        evictedBytes.add(bytes);
    }
}
