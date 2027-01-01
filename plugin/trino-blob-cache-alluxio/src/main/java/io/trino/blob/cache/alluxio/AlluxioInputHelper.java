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
package io.trino.blob.cache.alluxio;

import alluxio.client.file.CacheContext;
import alluxio.client.file.URIStatus;
import alluxio.client.file.cache.CacheManager;
import alluxio.client.file.cache.PageId;
import alluxio.client.file.cache.store.PageStoreDir;
import alluxio.conf.AlluxioConfiguration;
import alluxio.conf.PropertyKey;
import com.google.common.collect.ImmutableList;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;

import java.nio.ByteBuffer;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_LOCATION;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_READ_POSITION;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_READ_SIZE;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_WRITE_POSITION;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_WRITE_SIZE;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_KEY;
import static io.trino.filesystem.tracing.Tracing.withTracing;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

// Inspired by https://github.com/Alluxio/alluxio/blob/4e39eda0305a0042edaeae649b503b4508623619/dora/core/client/fs/src/main/java/alluxio/client/file/cache/LocalCacheFileInStream.java#L50
// We implement a variant of this class to enable positioned reads
public class AlluxioInputHelper
{
    private final Tracer tracer;
    private final URIStatus status;
    private final String cacheKey;
    private final CacheManager cacheManager;
    private final PageStoreDir cacheDirectory;
    private final AlluxioCacheStats statistics;
    private final String location;
    private final int pageSize;
    private final long fileLength;

    public AlluxioInputHelper(
            Tracer tracer,
            String location,
            String cacheKey,
            URIStatus status,
            CacheManager cacheManager,
            PageStoreDir cacheDirectory,
            AlluxioConfiguration configuration,
            AlluxioCacheStats statistics)
    {
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.status = requireNonNull(status, "status is null");
        this.cacheKey = requireNonNull(cacheKey, "cacheKey is null");
        this.fileLength = status.getLength();
        this.cacheManager = requireNonNull(cacheManager, "cacheManager is null");
        this.cacheDirectory = requireNonNull(cacheDirectory, "cacheDirectory is null");
        this.pageSize = (int) requireNonNull(configuration, "configuration is null").getBytes(PropertyKey.USER_CLIENT_CACHE_PAGE_SIZE);
        this.statistics = requireNonNull(statistics, "statistics is null");
        this.location = requireNonNull(location, "location is null");
    }

    /**
     * @param cachedLength number of requested bytes copied from the cache
     * @param missingRanges ranges left to load, in order, with adjacent missing pages combined
     */
    public record CacheRead(int cachedLength, List<MissingRange> missingRanges) {}

    /**
     * @param offset offset from the start of the requested range
     */
    public record MissingRange(int offset, int length) {}

    public CacheRead doCacheRead(long position, byte[] bytes, int offset, int length)
    {
        Span span = tracer.spanBuilder("Alluxio.readCached")
                .setAttribute(CACHE_KEY, cacheKey)
                .setAttribute(CACHE_FILE_LOCATION, location)
                .setAttribute(CACHE_FILE_READ_SIZE, (long) length)
                .setAttribute(CACHE_FILE_READ_POSITION, position)
                .startSpan();

        return withTracing(span, () -> doInternalCacheRead(position, bytes, offset, length));
    }

    private CacheRead doInternalCacheRead(long position, byte[] bytes, int offset, int length)
    {
        ImmutableList.Builder<MissingRange> missingRanges = ImmutableList.builder();
        int cachedLength = 0;
        int missingLength = 0;
        int processed = 0;
        while (processed < length) {
            long page = (position + processed) / pageSize;
            int pageOffset = (int) ((position + processed) % pageSize);
            int requested = min(pageSize - pageOffset, length - processed);
            int read = readPageFromCache(page, pageOffset, bytes, offset + processed, requested);
            // The result is 0 when the page is not cached and -1 when it cannot be read, for example
            // during a concurrent put. Both are misses.
            if (read <= 0) {
                missingLength += requested;
                processed += requested;
                continue;
            }
            if (missingLength > 0) {
                missingRanges.add(new MissingRange(processed - missingLength, missingLength));
                missingLength = 0;
            }
            cachedLength += read;
            processed += read;
        }
        if (missingLength > 0) {
            missingRanges.add(new MissingRange(processed - missingLength, missingLength));
        }
        statistics.recordCacheRead(cachedLength);
        return new CacheRead(cachedLength, missingRanges.build());
    }

    private int readPageFromCache(long currentPage, int currentPageOffset, byte[] buffer, int offset, int bytesToReadInPage)
    {
        CacheContext cacheContext = status.getCacheContext();
        PageId pageId = new PageId(cacheContext.getCacheIdentifier(), currentPage);
        return cacheManager.get(pageId, currentPageOffset, bytesToReadInPage, buffer, offset, cacheContext);
    }

    public record PageAlignedRead(long pageStart, long pageEnd, int pageOffset)
    {
        public int length()
        {
            return (int) (pageEnd - pageStart);
        }
    }

    public PageAlignedRead alignRead(long position, long length)
    {
        long pageStart = position - (position % pageSize);
        int pageOffset = (int) (position % pageSize);
        long readEnd = position + length;
        long alignedReadEnd = readEnd + (pageSize - (readEnd % pageSize)) % pageSize;
        long pageEnd = min(alignedReadEnd, fileLength);
        return new PageAlignedRead(pageStart, pageEnd, pageOffset);
    }

    // Alluxio logs an error for every put into a directory that has no room for a page and no page to evict
    private boolean hasRoomForPage()
    {
        return cacheDirectory.getCachedBytes() > 0 || cacheDirectory.getCapacityBytes() >= pageSize;
    }

    // Put length bytes from readBuffer into cache between pageStart and pageEnd
    public void putCache(long pageStart, long pageEnd, byte[] readBuffer, int length)
    {
        if (!hasRoomForPage()) {
            return;
        }
        Span span = tracer.spanBuilder("Alluxio.writeCache")
                .setAttribute(CACHE_KEY, cacheKey)
                .setAttribute(CACHE_FILE_LOCATION, location)
                .setAttribute(CACHE_FILE_WRITE_SIZE, (long) length)
                .setAttribute(CACHE_FILE_WRITE_POSITION, pageStart)
                .startSpan();
        withTracing(span, () -> {
            checkArgument(pageStart + length <= pageEnd);
            long end = pageEnd;
            if (pageStart + length < pageEnd) {
                end = pageStart + length - (length % pageSize);
            }
            int offset = 0;
            long currentPageStart = pageStart;
            while (currentPageStart < end) {
                long currentPage = currentPageStart / pageSize;
                int currentPageSize = (int) min(pageSize, pageEnd - currentPageStart);
                PageId pageId = new PageId(status.getCacheContext().getCacheIdentifier(), currentPage);
                cacheManager.put(pageId, ByteBuffer.wrap(readBuffer, offset, currentPageSize));
                currentPageStart += currentPageSize;
                offset += pageSize;
            }
        });
    }
}
