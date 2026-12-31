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
import io.airlift.slice.Slice;
import io.trino.execution.v2.ExecutionContext;
import io.trino.spi.Page;
import io.trino.spiller.SpillerStats;
import jakarta.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Uninterruptibles.getUninterruptibly;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// Frames pages on the driver thread into one buffer while an IO executor
/// writes the other, so a run never has more than one write in flight or uses
/// more than two buffers.
final class BufferedRunWriter
        implements SpillRunWriter
{
    private final int channelCount;
    private final SpillPageFramer framer;
    private final SpillRunOutput output;
    private final SpillerStats spillerStats;
    private final int bufferBytes;
    private final ExecutionContext context;

    // filled on the driver; the spare buffer belongs to the write in flight
    @Nullable
    private byte[] buffer;
    private int bufferPosition;
    @Nullable
    private byte[] spare;
    private ListenableFuture<?> write = immediateVoidFuture();

    private long rowCount;
    private long uncompressedBytes;
    private long diskBytes;
    private int maxFrameBytes;
    private boolean failed;
    private boolean sealed;
    private boolean closed;
    // Stops the IO in flight early, so close waits for at most one call to the output.
    private volatile boolean aborted;

    BufferedRunWriter(int channelCount, SpillPageFramer framer, SpillRunOutput output, SpillerStats spillerStats, int bufferBytes, ExecutionContext context)
    {
        this.channelCount = channelCount;
        this.framer = requireNonNull(framer, "framer is null");
        this.output = requireNonNull(output, "output is null");
        this.spillerStats = requireNonNull(spillerStats, "spillerStats is null");
        this.bufferBytes = bufferBytes;
        this.context = requireNonNull(context, "context is null");
        this.buffer = new byte[bufferBytes];
    }

    @Override
    public void append(Page page)
    {
        checkArgument(page.getChannelCount() == channelCount, "Page has %s channels, but the run has %s", page.getChannelCount(), channelCount);
        checkWritable();
        if (page.getPositionCount() == 0) {
            return;
        }
        try {
            List<Slice> frame = framer.frame(page, diskBytes);
            int frameBytes = 0;
            for (Slice part : frame) {
                frameBytes = addExact(frameBytes, part.length());
            }
            // Charge the bytes before writing them, so a run stops or moves before it passes a spill limit.
            output.charge(frameBytes);
            diskBytes += frameBytes;
            maxFrameBytes = max(maxFrameBytes, frameBytes);
            spillerStats.addToTotalSpilledBytes(frameBytes);
            rowCount += page.getPositionCount();
            uncompressedBytes += page.getSizeInBytes();
            for (Slice part : frame) {
                write(part);
            }
        }
        catch (Throwable failure) {
            failed = true;
            throw failure;
        }
    }

    @Override
    public long writtenDiskBytes()
    {
        checkState(!closed, "Spill run is closed");
        return diskBytes;
    }

    @Override
    public SpillRunHandle seal()
    {
        checkWritable();
        SpillRunHandle handle;
        try {
            if (bufferPosition > 0) {
                flush();
            }
            context.awaitSpillIo(write);
            handle = output.seal(rowCount, uncompressedBytes, diskBytes, maxFrameBytes);
        }
        catch (Throwable failure) {
            failed = true;
            throw failure;
        }
        sealed = true;
        buffer = null;
        spare = null;
        return handle;
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        buffer = null;
        if (sealed) {
            // The sealed run owns its bytes and their spill space.
            return;
        }
        aborted = true;
        settle(write);
        spare = null;
        output.abort();
    }

    private void checkWritable()
    {
        checkState(!closed && !sealed, "Spill run is already sealed or closed");
        checkState(!failed, "Spill run failed");
    }

    private void write(Slice bytes)
    {
        int offset = 0;
        while (offset < bytes.length()) {
            int length = min(bufferBytes - bufferPosition, bytes.length() - offset);
            bytes.getBytes(offset, buffer, bufferPosition, length);
            bufferPosition += length;
            offset += length;
            if (bufferPosition == bufferBytes) {
                flush();
            }
        }
    }

    private void flush()
    {
        // The spare buffer stays with the previous write until it settles.
        context.awaitSpillIo(write);
        byte[] full = buffer;
        int length = bufferPosition;
        if (spare == null) {
            spare = new byte[bufferBytes];
        }
        buffer = spare;
        spare = full;
        bufferPosition = 0;
        write = output.prepareWrite().submit(() -> writeFully(full, length));
    }

    private void writeFully(byte[] bytes, int length)
    {
        ByteBuffer source = ByteBuffer.wrap(bytes, 0, length);
        while (source.hasRemaining() && !aborted) {
            output.write(source);
        }
    }

    /// Wait for IO without the driver, which cannot wait once it is canceled.
    /// The wait is bounded by one buffer. A failure here reached, or will
    /// reach, the owner through its own wait, so closing only needs the IO to
    /// stop using its buffer.
    static void settle(Future<?> io)
    {
        try {
            getUninterruptibly(io);
        }
        catch (ExecutionException | CancellationException _) {
            // the owner sees the failure through its own wait
        }
    }
}
