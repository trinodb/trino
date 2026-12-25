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

import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.trino.execution.buffer.BufferSegment.PageRange;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.OptionalLong;

import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/// How far one consumer has read its partition. The next page it gets is the
/// first one that it has not acknowledged, unless it reads ahead.
///
/// The lock of the buffer guards this, except for [#info()].
final class ConsumerCursor
{
    private final OutputBufferId bufferId;
    private final BufferPartition partition;

    private long acknowledged;
    private long acknowledgedBytes;
    private boolean noMorePages;
    private boolean destroyed;
    private long newestReaderId = -1;
    // for readers without the lock
    private volatile PipelinedBufferInfo info;

    /// The request that waits for the next page.
    @Nullable
    PendingRead pendingRead;
    /// The read of the pages that the last request asked for, when they are spilled.
    /// It outlives the request, because a client gives up after a while and asks again.
    @Nullable
    SpilledRead spilledRead;

    ConsumerCursor(OutputBufferId bufferId, BufferPartition partition)
    {
        this.bufferId = requireNonNull(bufferId, "bufferId is null");
        this.partition = requireNonNull(partition, "partition is null");
        updateInfo();
    }

    BufferPartition partition()
    {
        return partition;
    }

    /// The sequence id of the first page that is not acknowledged.
    long acknowledged()
    {
        return acknowledged;
    }

    void acknowledge(long sequence)
    {
        acknowledgedBytes += partition.bytes(acknowledged, sequence);
        acknowledged = sequence;
        updateInfo();
    }

    void setNoMorePages()
    {
        noMorePages = true;
    }

    boolean isDestroyed()
    {
        return destroyed;
    }

    void destroy()
    {
        destroyed = true;
        updateInfo();
    }

    /// Whether a client that has the pages before `sequence` has everything it will ever get.
    boolean isComplete(long sequence)
    {
        return destroyed || (noMorePages && sequence == partition.nextSequence());
    }

    /// The highest id of a reader that read ahead, or -1.
    long newestReaderId()
    {
        return newestReaderId;
    }

    void setNewestReaderId(long readerId)
    {
        newestReaderId = readerId;
    }

    PipelinedBufferInfo info()
    {
        return info;
    }

    void updateInfo()
    {
        info = new PipelinedBufferInfo(
                bufferId,
                partition.rowCount(),
                partition.nextSequence(),
                destroyed ? 0 : toIntExact(partition.nextSequence() - acknowledged),
                destroyed ? 0 : partition.byteCount() - acknowledgedBytes,
                acknowledged,
                destroyed);
    }

    /// @param readerId which reader reads ahead. Empty for a request that asks for the first page not acknowledged.
    record PendingRead(long sequence, long maxBytes, OptionalLong readerId, SettableFuture<BufferResult> result)
    {
        boolean isReadAhead()
        {
            return readerId.isPresent();
        }
    }

    /// A read of pages in one range, starting at a sequence id. It is queued, then
    /// reading, and then keeps the pages until a request takes them or the buffer
    /// needs the memory.
    static final class SpilledRead
    {
        final ConsumerCursor cursor;
        final PageRange range;
        final long sequence;
        final long endSequence;

        /// What the buffer has charged for this read.
        long chargedBytes;
        @Nullable
        List<Slice> pages;

        SpilledRead(ConsumerCursor cursor, PageRange range, long sequence, long endSequence)
        {
            this.cursor = requireNonNull(cursor, "cursor is null");
            this.range = requireNonNull(range, "range is null");
            this.sequence = sequence;
            this.endSequence = endSequence;
        }
    }
}
