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
import io.trino.execution.buffer.BufferSegment.PageRange;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;

import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static java.lang.Math.min;

/// The output of one partition, and the consumers that read it. Its pages have
/// consecutive sequence ids, and those that no consumer needs are gone.
///
/// The lock of the buffer guards this.
final class BufferPartition
{
    private final int id;
    private final List<ConsumerCursor> consumers = new ArrayList<>();
    // By the first sequence id that each range had. A range that drops its first pages keeps its key.
    private final NavigableMap<Long, PageRange> ranges = new TreeMap<>();
    private long firstNeeded;
    private long nextSequence;
    private long rowCount;
    private long byteCount;

    BufferPartition(int id)
    {
        this.id = id;
    }

    /// The consumers that are not destroyed.
    List<ConsumerCursor> consumers()
    {
        return consumers;
    }

    /// The sequence id of the next page to arrive, which is also how many did so far.
    long nextSequence()
    {
        return nextSequence;
    }

    long rowCount()
    {
        return rowCount;
    }

    long byteCount()
    {
        return byteCount;
    }

    void append(BufferSegment segment, Slice page)
    {
        PageRange newRange = segment.append(id, nextSequence, page);
        if (newRange != null) {
            ranges.put(nextSequence, newRange);
        }
        nextSequence++;
        rowCount += getSerializedPagePositionCount(page);
        byteCount += page.getRetainedSize();
    }

    /// The range that holds `sequence`, and those after it.
    Collection<PageRange> rangesFrom(long sequence)
    {
        return ranges.tailMap(ranges.floorKey(sequence), true).values();
    }

    /// The bytes of the pages in `[startSequence, endSequence)`, which must all still be needed.
    long bytes(long startSequence, long endSequence)
    {
        long bytes = 0;
        long sequence = startSequence;
        while (sequence < endSequence) {
            PageRange range = ranges.floorEntry(sequence).getValue();
            long rangeEnd = min(endSequence, range.endSequence());
            bytes += range.bytes(sequence, rangeEnd);
            sequence = rangeEnd;
        }
        return bytes;
    }

    /// Release the needed pages before `endSequence`. Returns what each segment released.
    List<ReleasedPages> release(long endSequence)
    {
        ImmutableList.Builder<ReleasedPages> released = ImmutableList.builder();
        while (firstNeeded < endSequence) {
            PageRange range = ranges.firstEntry().getValue();
            long rangeEnd = min(endSequence, range.endSequence());
            if (rangeEnd == range.endSequence()) {
                ranges.pollFirstEntry();
            }
            long bytes = range.release(firstNeeded, rangeEnd);
            released.add(new ReleasedPages(range.segment(), rangeEnd - firstNeeded, bytes));
            firstNeeded = rangeEnd;
        }
        return released.build();
    }

    /// Forget all pages. Consumers keep their positions.
    void clear()
    {
        ranges.clear();
        firstNeeded = nextSequence;
    }

    record ReleasedPages(BufferSegment segment, long pageCount, long bytes) {}
}
