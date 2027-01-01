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

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.function.Supplier;

import static com.google.common.base.Verify.verify;
import static java.nio.channels.FileChannel.MapMode.READ_ONLY;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.READ;
import static java.util.Objects.requireNonNull;

/**
 * One slot in a directory's fixed-size mapping table. A reader pins the mapping until it closes
 * its PageFile. An invalidated mapping stays in its slot until the last reader releases it, so
 * even concurrent eviction cannot exceed the limit. Reads themselves run outside the monitor.
 */
@ThreadSafe
final class PageMapping
{
    private static final int REPEATED_MISSES_BEFORE_REPLACEMENT = 8;

    private final DiskStats stats;
    private final AccessSketch sketch;

    private PageId candidate;
    private int repeatedMisses;
    private PageId page;
    private Arena arena;
    private MemorySegment segment;
    private int readers;
    private boolean closed;

    PageMapping(DiskStats stats, AccessSketch sketch)
    {
        this.stats = requireNonNull(stats, "stats is null");
        this.sketch = requireNonNull(sketch, "sketch is null");
    }

    // Length lookups can reuse a mapping, but should not influence which data pages are mapped.
    synchronized boolean tryAcquireExisting(PageId requested)
            throws ClosedByInterruptException
    {
        if (!requested.equals(page)) {
            return false;
        }
        if (Thread.currentThread().isInterrupted()) {
            throw new ClosedByInterruptException();
        }
        readers++;
        return true;
    }

    synchronized boolean tryAcquire(PageId requested, Supplier<Path> path, long size)
            throws ClosedByInterruptException
    {
        if (closed) {
            return false;
        }
        if (Thread.currentThread().isInterrupted()) {
            throw new ClosedByInterruptException();
        }
        if (requested.equals(page) && segment.byteSize() == size) {
            candidate = null;
            repeatedMisses = 0;
            readers++;
            return true;
        }

        if (readers > 0 || !isRepeatOpen(requested)) {
            candidate = requested;
            return false;
        }
        candidate = null;

        // With more pages than slots, a repeat open alone can replace a useful mapping every
        // few reads. Count pairs of opens that could have used a mapping since the last hit.
        // Single opens from a scan do not count towards replacing an occupied slot.
        repeatedMisses++;
        if (page != null && repeatedMisses < REPEATED_MISSES_BEFORE_REPLACEMENT) {
            return false;
        }
        repeatedMisses = 0;
        unmap();
        Arena arena = Arena.ofShared();
        try {
            try (FileChannel channel = FileChannel.open(path.get(), READ, NOFOLLOW_LINKS)) {
                if (channel.size() != size) {
                    return false;
                }
                segment = channel.map(READ_ONLY, 0, size, arena);
            }
            this.arena = arena;
            page = requested;
            readers++;
            stats.recordPageMapping();
            return true;
        }
        catch (ClosedByInterruptException e) {
            throw e;
        }
        catch (IOException | UnsupportedOperationException _) {
            // Mapping is optional. Fall back to the usual file read, including its error handling.
            return false;
        }
        finally {
            if (this.arena == null) {
                arena.close();
            }
        }
    }

    private boolean isRepeatOpen(PageId requested)
    {
        // A scan of more pages than slots may never open the same page twice in a row.
        // For an empty slot, the directory's access sketch also identifies repeat visits.
        return requested.equals(candidate) || (page == null && sketch.accesses(requested.hash()) > 0);
    }

    // Only while pinned. In particular CRC32C changes the buffer position, so each reader needs its own view.
    ByteBuffer buffer()
    {
        return segment.asByteBuffer();
    }

    synchronized void release()
    {
        verify(readers > 0, "Mapping is not pinned");
        readers--;
        if (page == null && readers == 0) {
            unmap();
        }
    }

    synchronized void invalidate(PageId deleted)
    {
        if (deleted.equals(page)) {
            unmap();
        }
    }

    synchronized void close()
    {
        closed = true;
        unmap();
    }

    private void unmap()
    {
        page = null;
        if (readers == 0 && arena != null) {
            arena.close();
            arena = null;
            segment = null;
        }
    }
}
