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

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.trino.blob.cache.local.PageFile.BlobMetadata;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;

import java.io.EOFException;
import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_LOCATION;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_READ_POSITION;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_READ_SIZE;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_WRITE_POSITION;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_WRITE_SIZE;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_KEY;
import static io.trino.filesystem.tracing.Tracing.withTracing;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

/**
 * Reads a blob from its cached pages, and loads missing pages from the source.
 */
@ThreadSafe
final class LocalBlob
        implements Blob
{
    // Missing pages next to each other are loaded with one request of up to this size
    private static final int MAX_LOAD_SIZE = 8 * 1024 * 1024;

    private final Tracer tracer;
    private final LocalBlobCache cache;
    private final CacheKey key;
    private final PageId firstPage;
    private final BlobSource source;
    // Sources are not thread safe. Only held to load missing pages and to close the source.
    private final ReentrantLock sourceLock = new ReentrantLock();
    private final String location;
    private final BlobMetadata metadata;
    private final long invalidationCountAtOpen;
    private final int pageSize;
    private final LocalBlobCacheStats statistics;

    private final AtomicLong cachedSize = new AtomicLong();
    private final AtomicLong loadedSize = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean();

    // The most recently read page is kept open for the next read. A read takes it out while using
    // it, so concurrent reads never share a file.
    private final AtomicReference<PageFile> openPage = new AtomicReference<>();
    // Keeps small sequential reads from loading the same page again when it could not be stored
    private volatile UnstoredPage unstoredPage;
    // Pages this blob has read or loaded, so it counts as at most one access of each page
    private final AccessedPages accessedPages = new AccessedPages();

    LocalBlob(
            Tracer tracer,
            LocalBlobCache cache,
            CacheKey key,
            PageId firstPage,
            BlobSource source,
            BlobMetadata metadata,
            long invalidationCountAtOpen,
            LocalBlobCacheStats statistics)
    {
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.cache = requireNonNull(cache, "cache is null");
        this.key = requireNonNull(key, "key is null");
        this.firstPage = requireNonNull(firstPage, "firstPage is null");
        this.source = requireNonNull(source, "source is null");
        this.location = source.toString();
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.invalidationCountAtOpen = invalidationCountAtOpen;
        this.pageSize = cache.pageSize();
        this.statistics = requireNonNull(statistics, "statistics is null");
    }

    @Override
    public long length()
    {
        return metadata.length();
    }

    @Override
    public void read(long position, byte[] buffer, int offset, int readLength)
            throws IOException
    {
        checkFromIndexSize(offset, readLength, buffer.length);
        if (closed.get()) {
            throw new IOException("Blob is closed: " + this);
        }
        if (position < 0) {
            throw new IOException("Negative seek offset");
        }
        if (readLength > length() - position) {
            throw new EOFException("Read past end of file %s: position %s, length %s, file length %s".formatted(location, position, readLength, length()));
        }

        long lastIndex = (position + readLength - 1) / pageSize;
        boolean rememberLength = metadata.canRememberLength() && readLength > 0 && position >= pageSize && lastIndex == (length() - 1) / pageSize;
        while (readLength > 0) {
            int read = readCached(position, buffer, offset, readLength);
            if (read < readLength) {
                read += load(position + read, buffer, offset + read, readLength - read);
            }
            position += read;
            offset += read;
            readLength -= read;
        }
        if (rememberLength) {
            cache.rememberLength(firstPage, metadata, invalidationCountAtOpen);
        }
    }

    /**
     * Reads the range up to the first page that is not cached, and returns the number of bytes read.
     */
    private int readCached(long position, byte[] buffer, int offset, int readLength)
            throws IOException
    {
        Span span = startSpan("LocalCache.readCached", CACHE_FILE_READ_POSITION, position, CACHE_FILE_READ_SIZE, readLength);
        return withTracing(span, () -> {
            int totalRead = 0;
            while (totalRead < readLength) {
                long pageIndex = (position + totalRead) / pageSize;
                int pagePosition = (int) ((position + totalRead) % pageSize);
                int read = min(readLength - totalRead, pageSize - pagePosition);
                if (!readCachedPage(firstPage.withIndex(pageIndex), pagePosition, buffer, offset + totalRead, read)) {
                    break;
                }
                totalRead += read;
            }
            statistics.recordCacheRead(totalRead);
            cachedSize.addAndGet(totalRead);
            return totalRead;
        });
    }

    private boolean readCachedPage(PageId page, int position, byte[] buffer, int offset, int readLength)
            throws ClosedByInterruptException
    {
        UnstoredPage unstoredPage = this.unstoredPage;
        if (unstoredPage != null && unstoredPage.index() == page.index()) {
            unstoredPage.data().getBytes(position, buffer, offset, readLength);
            return true;
        }

        CacheDirectory directory = cache.directory(page);
        PageFile file = openPage.getAndSet(null);
        if (file != null && !file.page().equals(page)) {
            CacheDirectory.closeQuietly(file);
            file = null;
        }
        if (file == null) {
            Optional<PageFile> opened = directory.open(page, length());
            if (opened.isEmpty()) {
                return false;
            }
            file = opened.get();
        }
        try {
            if (!directory.read(file, position, buffer, offset, readLength)) {
                CacheDirectory.closeQuietly(file);
                return false;
            }
        }
        catch (IOException e) {
            CacheDirectory.closeQuietly(file);
            directory.recordFailedRead(page, e);
            return false;
        }
        catch (Throwable e) {
            CacheDirectory.closeQuietly(file);
            throw e;
        }
        releasePage(file);
        if (accessedPages.add(page.index())) {
            directory.recordAccess(page);
        }
        return true;
    }

    private void releasePage(PageFile file)
    {
        PageFile previous = openPage.getAndSet(file);
        if (previous != null) {
            CacheDirectory.closeQuietly(previous);
        }
        if (closed.get()) {
            closeOpenPage();
        }
    }

    private void closeOpenPage()
    {
        PageFile file = openPage.getAndSet(null);
        if (file != null) {
            CacheDirectory.closeQuietly(file);
        }
    }

    /**
     * Loads the page containing the position, along with directly following pages that the read also
     * needs and that are not cached. Returns the number of bytes of the read this covers.
     */
    private int load(long position, byte[] buffer, int offset, int readLength)
            throws IOException
    {
        long firstIndex = position / pageSize;
        long lastIndex = (position + readLength - 1) / pageSize;
        long endIndex = firstIndex + 1;
        long maxEndIndex = min(lastIndex + 1, firstIndex + max(1, MAX_LOAD_SIZE / pageSize));
        while (endIndex < maxEndIndex && !isCached(firstPage.withIndex(endIndex))) {
            endIndex++;
        }

        long loadStart = firstIndex * pageSize;
        int loadLength = toIntExact(min((endIndex - firstIndex) * pageSize, length() - loadStart));
        int loadOffset = toIntExact(position - loadStart);
        int read = min(readLength, loadLength - loadOffset);
        if (loadOffset == 0 && loadLength == read) {
            readSource(loadStart, buffer, offset, loadLength);
            store(firstIndex, buffer, offset, loadLength, false);
        }
        else {
            byte[] loaded = new byte[loadLength];
            readSource(loadStart, loaded, 0, loadLength);
            store(firstIndex, loaded, 0, loadLength, true);
            System.arraycopy(loaded, loadOffset, buffer, offset, read);
        }
        statistics.recordExternalRead(loadLength);
        loadedSize.addAndGet(loadLength);
        return read;
    }

    private void readSource(long position, byte[] buffer, int offset, int readLength)
            throws IOException
    {
        sourceLock.lock();
        try {
            // The query was canceled, see CacheDirectory.recordFailedRead
            if (Thread.currentThread().isInterrupted()) {
                throw new ClosedByInterruptException();
            }
            if (closed.get()) {
                throw new IOException("Blob is closed: " + this);
            }
            source.readFully(position, buffer, offset, readLength);
        }
        finally {
            sourceLock.unlock();
        }
    }

    private boolean isCached(PageId page)
    {
        return cache.directory(page).contains(page);
    }

    private void store(long firstIndex, byte[] data, int offset, int dataLength, boolean partiallyRead)
    {
        Span span = startSpan("LocalCache.writeCache", CACHE_FILE_WRITE_POSITION, firstIndex * pageSize, CACHE_FILE_WRITE_SIZE, dataLength);
        withTracing(span, () -> {
            for (int position = 0; position < dataLength; position += pageSize) {
                if (Thread.currentThread().isInterrupted()) {
                    // Every write would fail
                    return;
                }
                PageId page = firstPage.withIndex(firstIndex + position / pageSize);
                int pageLength = min(pageSize, dataLength - position);
                // Counted like a hit, even when the page is not stored. Otherwise new pages would always rank
                // below old ones that were hit, and a new working set could never replace the old one.
                if (accessedPages.add(page.index())) {
                    cache.directory(page).recordAccess(page);
                }
                boolean stored = cache.directory(page).write(page, metadata, data, offset + position, pageLength);
                if (!stored && partiallyRead && position + pageLength == dataLength) {
                    unstoredPage = new UnstoredPage(page.index(), Slices.wrappedBuffer(data, offset + position, pageLength).copy());
                }
            }
            if (closed.get()) {
                unstoredPage = null;
            }
        });
    }

    private Span startSpan(String name, AttributeKey<Long> positionAttribute, long position, AttributeKey<Long> sizeAttribute, long size)
    {
        Span span = tracer.spanBuilder(name).startSpan();
        if (span.isRecording()) {
            span.setAttribute(CACHE_KEY, key.toString())
                    .setAttribute(CACHE_FILE_LOCATION, location)
                    .setAttribute(positionAttribute, position)
                    .setAttribute(sizeAttribute, size);
        }
        return span;
    }

    @Override
    public long cachedSize()
    {
        return cachedSize.get();
    }

    @Override
    public long loadedSize()
    {
        return loadedSize.get();
    }

    @Override
    public String toString()
    {
        return location;
    }

    @Override
    public void close()
            throws IOException
    {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        closeOpenPage();
        unstoredPage = null;
        sourceLock.lock();
        try {
            source.close();
        }
        finally {
            sourceLock.unlock();
        }
    }

    // Track page indexes in chunks of 2,048 bits (256 bytes covering 2 GiB at the default 1 MiB page size).
    // Grow the first bitmap on demand for small blobs. Only create the map when a second chunk is touched,
    // and allocate subsequent bitmaps at full size to avoid repeated growth during sequential reads.
    @VisibleForTesting
    @ThreadSafe
    static final class AccessedPages
    {
        private static final int PAGES_PER_CHUNK = 2048;

        private long currentChunkIndex;
        private BitSet currentChunk;
        private Map<Long, BitSet> chunks;

        public synchronized boolean add(long pageIndex)
        {
            long chunkIndex = pageIndex / PAGES_PER_CHUNK;
            if (currentChunk == null) {
                currentChunk = new BitSet();
                currentChunkIndex = chunkIndex;
            }
            else if (chunkIndex != currentChunkIndex) {
                if (chunks == null) {
                    chunks = new HashMap<>();
                    chunks.put(currentChunkIndex, currentChunk);
                }
                currentChunk = chunks.computeIfAbsent(chunkIndex, _ -> new BitSet(PAGES_PER_CHUNK));
                currentChunkIndex = chunkIndex;
            }

            int bitIndex = (int) (pageIndex % PAGES_PER_CHUNK);
            if (currentChunk.get(bitIndex)) {
                return false;
            }
            currentChunk.set(bitIndex);
            return true;
        }
    }

    private record UnstoredPage(long index, Slice data) {}
}
