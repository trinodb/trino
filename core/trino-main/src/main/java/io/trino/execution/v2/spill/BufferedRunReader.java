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
package io.trino.execution.v2.spill;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import io.trino.execution.v2.ExecutionContext;
import io.trino.spi.Page;
import jakarta.annotation.Nullable;

import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.trino.execution.v2.spill.BufferedRunWriter.settle;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

/// Decodes the pages of a byte range on the driver thread from one buffer
/// while the IO executor fills the other, so a reader never has more than one
/// read in flight or uses more than two buffers.
final class BufferedRunReader
        implements SpillRunReader
{
    private final SpillRunInput input;
    private final long endOffset;
    private final int bufferBytes;
    private final ListeningExecutorService executor;
    private final ExecutionContext context;
    private final Iterator<Page> pages;
    private final AtomicLong diskBytesRead = new AtomicLong();

    // read on the driver; the prefetch buffer belongs to the read in flight
    @Nullable
    private byte[] chunk;
    private int chunkPosition;
    private int chunkLength;
    @Nullable
    private byte[] prefetchBuffer;
    @Nullable
    private ListenableFuture<Integer> prefetch;
    private long nextReadOffset;
    private boolean closed;
    // Stops the IO in flight early, so close waits for at most one call to the input.
    private volatile boolean aborted;

    /// Read the pages in `[startOffset, endOffset)` of a run. `decoder` turns
    /// the bytes of that range into pages, reading no further ahead than the
    /// page asked for. Its pages must not share memory with the stream's
    /// buffers, which are reused.
    BufferedRunReader(
            SpillRunInput input,
            long startOffset,
            long endOffset,
            Function<InputStream, Iterator<Page>> decoder,
            int bufferBytes,
            ListeningExecutorService executor,
            ExecutionContext context)
    {
        this.input = requireNonNull(input, "input is null");
        this.nextReadOffset = startOffset;
        this.endOffset = endOffset;
        this.bufferBytes = bufferBytes;
        this.executor = requireNonNull(executor, "executor is null");
        this.context = requireNonNull(context, "context is null");
        this.pages = decoder.apply(new ChunkInput());
        startPrefetch();
    }

    @Nullable
    @Override
    public Page nextPage()
    {
        checkState(!closed, "Spill run reader is closed");
        if (!pages.hasNext()) {
            return null;
        }
        return pages.next();
    }

    @Override
    public long readDiskBytes()
    {
        return diskBytesRead.get();
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        aborted = true;
        if (prefetch != null) {
            settle(prefetch);
            prefetch = null;
        }
        chunk = null;
        prefetchBuffer = null;
        input.close();
    }

    private void startPrefetch()
    {
        if (nextReadOffset == endOffset) {
            prefetch = null;
            return;
        }
        if (prefetchBuffer == null) {
            // A range that fits one buffer never needs the second.
            prefetchBuffer = new byte[bufferBytes];
        }
        byte[] target = prefetchBuffer;
        long offset = nextReadOffset;
        int length = toIntExact(min(target.length, endOffset - offset));
        nextReadOffset += length;
        prefetch = executor.submit(() -> readFully(target, offset, length));
    }

    private int readFully(byte[] target, long offset, int length)
    {
        ByteBuffer destination = ByteBuffer.wrap(target, 0, length);
        while (destination.hasRemaining() && !aborted) {
            int read = input.read(offset + destination.position(), destination);
            diskBytesRead.addAndGet(read);
        }
        return length;
    }

    /// Returns false at the end of the range.
    private boolean nextChunk()
    {
        if (prefetch == null) {
            return false;
        }
        context.awaitSpillIo(prefetch);
        int length = getDone(prefetch);
        byte[] filled = prefetchBuffer;
        prefetchBuffer = chunk;
        chunk = filled;
        chunkPosition = 0;
        chunkLength = length;
        startPrefetch();
        return true;
    }

    private final class ChunkInput
            extends InputStream
    {
        @Override
        public int read()
        {
            if (!fillChunk()) {
                return -1;
            }
            return chunk[chunkPosition++] & 0xFF;
        }

        @Override
        public int read(byte[] bytes, int offset, int length)
        {
            checkFromIndexSize(offset, length, bytes.length);
            if (length == 0) {
                return 0;
            }
            if (!fillChunk()) {
                return -1;
            }
            int read = min(length, chunkLength - chunkPosition);
            System.arraycopy(chunk, chunkPosition, bytes, offset, read);
            chunkPosition += read;
            return read;
        }

        private boolean fillChunk()
        {
            while (chunkPosition == chunkLength) {
                if (!nextChunk()) {
                    return false;
                }
            }
            return true;
        }
    }
}
