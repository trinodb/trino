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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.execution.v2.spill.SpillSegmentStore.SpilledSegment;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;

/// Pages of all partitions that arrived at about the same time, and that are
/// spilled together. They are in memory until they have been written, and only
/// in the segment store from then on.
///
/// The lock of the buffer guards this and its [PageRange]s.
final class BufferSegment
{
    // the range, its keys and its entries in the maps of the segment and of the partition
    private static final int RANGE_BYTES = 200;
    // the size that a page had in memory, and where it starts in the store
    private static final int PAGE_BYTES = Integer.BYTES + Long.BYTES;

    // By partition, which is also the order the pages are written in.
    private final SortedMap<Integer, PageRange> ranges = new TreeMap<>();
    private long neededBytes;
    private boolean writing;
    @Nullable
    private SpilledSegment spilled;
    private long indexBytes;

    /// Bytes of the pages that a consumer still needs.
    long neededBytes()
    {
        return neededBytes;
    }

    /// Whether the pages are in memory and their write has not started. Until then, a page that nobody needs leaves memory at once.
    boolean isResident()
    {
        return !writing && spilled == null;
    }

    /// Null while the pages are in memory.
    @Nullable
    SpilledSegment spilled()
    {
        return spilled;
    }

    /// Add the next page of a partition. Returns the range that starts with it, or null when it continues one.
    @Nullable
    PageRange append(int partition, long sequence, Slice page)
    {
        checkState(isResident(), "Write of the segment has already started");
        neededBytes += page.getRetainedSize();
        PageRange range = ranges.get(partition);
        if (range != null) {
            range.append(page);
            return null;
        }
        range = new PageRange(partition, sequence);
        range.append(page);
        ranges.put(partition, range);
        return range;
    }

    /// The pages to write, in the order they will have in the spilled segment.
    List<Slice> startWrite()
    {
        checkState(isResident(), "Write of the segment has already started");
        writing = true;
        List<Slice> pages = new ArrayList<>();
        for (PageRange range : ranges.values()) {
            range.firstPage = pages.size();
            pages.addAll(range.pages);
        }
        return pages;
    }

    /// The memory to charge for what the buffer still knows about spilled pages. Zero while the pages are in memory.
    long indexBytes()
    {
        return indexBytes;
    }

    /// From now on the pages are read from the store.
    ///
    /// @param maxIndexBytes the limit for [#indexBytes()]
    void finishWrite(SpilledSegment spilled, long maxIndexBytes)
    {
        checkState(writing, "Segment is not being written");
        writing = false;
        this.spilled = spilled;
        indexBytes = min(maxIndexBytes, (long) ranges.size() * RANGE_BYTES + (long) spilled.pageOffsets().length() * PAGE_BYTES);
        for (PageRange range : ranges.values()) {
            range.pageBytes = range.pages.stream()
                    .mapToInt(page -> toIntExact(page.getRetainedSize()))
                    .toArray();
            range.pages = null;
        }
    }

    /// Forget the pages. Only for a segment that is not spilled, when the buffer has ended.
    void clear()
    {
        ranges.clear();
    }

    /// The ranges that have a page some consumer needs.
    List<PageRange> ranges()
    {
        return ImmutableList.copyOf(ranges.values());
    }

    /// Consecutive pages of one partition.
    final class PageRange
    {
        private final int partition;
        private long firstSequence;
        private int firstPage;

        // Either the pages, or when they are spilled the size each had in memory
        @Nullable
        private List<Slice> pages = new ArrayList<>();
        @Nullable
        private int[] pageBytes;

        private PageRange(int partition, long firstSequence)
        {
            this.partition = partition;
            this.firstSequence = firstSequence;
        }

        private void append(Slice page)
        {
            pages.add(page);
        }

        BufferSegment segment()
        {
            return BufferSegment.this;
        }

        int partition()
        {
            return partition;
        }

        /// The sequence id of the first page. A resident segment drops pages that nobody needs, so this may grow.
        long firstSequence()
        {
            return firstSequence;
        }

        long endSequence()
        {
            return firstSequence + pageCount();
        }

        int pageCount()
        {
            return pages != null ? pages.size() : pageBytes.length;
        }

        /// The index of the first page in the segment, once it is written.
        int firstPage()
        {
            return firstPage;
        }

        /// The pages from this sequence id on, which must be in memory.
        List<Slice> pagesFrom(long sequence)
        {
            checkState(pages != null, "Pages are spilled");
            return pages.subList(index(sequence), pages.size());
        }

        long bytes(long startSequence, long endSequence)
        {
            long bytes = 0;
            for (int i = index(startSequence); i < index(endSequence); i++) {
                bytes += pageBytes(i);
            }
            return bytes;
        }

        /// Where a read from `sequence` ends, so that its pages have at most `maxBytes`, unless the first one alone has more.
        long batchEnd(long sequence, long maxBytes)
        {
            int end = index(sequence);
            long bytes = pageBytes(end);
            end++;
            while (end < pageCount()) {
                bytes += pageBytes(end);
                if (bytes > maxBytes) {
                    break;
                }
                end++;
            }
            return firstSequence + end;
        }

        /// The index of a page in the spilled segment, or of the page after the last one.
        int segmentPage(long sequence)
        {
            return firstPage + index(sequence);
        }

        /// Forget the pages in `[startSequence, endSequence)`, the first ones that were needed. Returns their bytes.
        long release(long startSequence, long endSequence)
        {
            long bytes = bytes(startSequence, endSequence);
            neededBytes -= bytes;
            if (endSequence == endSequence()) {
                verify(ranges.remove(partition, this), "Range was already released");
            }
            else if (isResident()) {
                pages.subList(0, index(endSequence)).clear();
                firstSequence = endSequence;
            }
            return bytes;
        }

        private long pageBytes(int index)
        {
            return pages != null ? pages.get(index).getRetainedSize() : pageBytes[index];
        }

        private int index(long sequence)
        {
            return toIntExact(sequence - firstSequence);
        }
    }
}
