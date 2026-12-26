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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.buffer.PipelinedOutputBuffers.BufferType;
import io.trino.execution.v2.AdaptiveOutput.BufferedPage;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.metadata.Split;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.ToLongFunction;

import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static io.airlift.concurrent.MoreFutures.whenAnyComplete;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.buffer.PageSplitterUtil.splitPage;
import static io.trino.execution.v2.HashJoin.SPILL_BUFFER_BYTES;
import static io.trino.execution.v2.HashJoin.acquireSpillWriteHeadroom;
import static io.trino.execution.v2.HashJoin.minSpillWriteBytes;
import static io.trino.execution.v2.HashJoin.spillReaderBytes;
import static io.trino.execution.v2.HashJoin.spillWriterBufferBytes;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

// The one driver per task that spills the buffered output until its type is chosen, and then
// sends the runs and the pages still in memory
final class AdaptiveOutputDrain
        implements Source
{
    // The names and counts written with the blocks of a page
    private static final int MAX_HEADER_BYTES = 1024;

    private final AdaptiveOutput output;
    private final ExecutionContext context;
    // Null when the query cannot spill
    @Nullable
    private final SpillStorage spillStorage;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation readBuffer;
    private final ArrayDeque<SpilledRun> runs = new ArrayDeque<>();
    private final SpillRunMetrics metrics = new SpillRunMetrics();

    AdaptiveOutputDrain(AdaptiveOutput output, ExecutionContext context)
    {
        this.output = requireNonNull(output, "output is null");
        this.context = requireNonNull(context, "context is null");
        this.spillStorage = output.spillStorage();
        this.memory = OperatorMemory.create(context);
        this.readBuffer = memory.allocate("read buffer");
    }

    @Override
    public void start(Optional<Split> split)
    {
        if (spillStorage != null) {
            memory.registerOwner(new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return output.reclaimableBytes();
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    return spill(true);
                }
            });
        }
        output.setDrainStarted();
    }

    @Override
    public void produce(OperatorOutput sink)
    {
        ListenableFuture<Optional<BufferType>> decision = output.decision();
        while (!decision.isDone()) {
            ListenableFuture<Void> spillRequested = output.spillRequested();
            context.await(nonCancellationPropagating(whenAnyComplete(ImmutableList.of(decision, spillRequested))), OPERATOR);
            if (output.spillRequested().isDone() && !decision.isDone()) {
                spill(false);
            }
        }
        if (decision.resultNow().isEmpty()) {
            return;
        }
        // The pages stay reclaimable while they wait, so a reclaim can add another run
        while (true) {
            // First the pages that nothing but sending them can free, so reading a run has their memory
            BufferedPage buffered = output.pollUnspillablePage();
            if (buffered == null && !runs.isEmpty()) {
                if (!sendRun(runs.peek(), sink)) {
                    return;
                }
                spillStorage.deleteRun(runs.remove().handle());
                continue;
            }
            if (buffered == null) {
                buffered = output.pollPage();
            }
            if (buffered == null) {
                return;
            }
            try {
                if (!sink.emitPage(buffered.page())) {
                    return;
                }
            }
            finally {
                output.free(buffered.retainedBytes());
            }
        }
    }

    private boolean sendRun(SpilledRun run, OperatorOutput sink)
    {
        long startNanos = System.nanoTime();
        long uncompressedBytes = 0;
        try {
            // Before the reader allocates them, reserve the largest page as stored and as decoded
            long readerBytes = spillReaderBytes(spillStorage, max(DEFAULT_MAX_PAGE_SIZE_IN_BYTES, run.handle().maxFrameBytes()));
            readBuffer.reserve(addExact(readerBytes, run.maxDecodedBytes()));
            SpillRunReader reader = spillStorage.openRun(run.handle(), output.types(), SPILL_BUFFER_BYTES, context);
            try (reader) {
                for (Page page = reader.nextPage(); page != null; page = reader.nextPage()) {
                    uncompressedBytes += page.getSizeInBytes();
                    readBuffer.reserve(addExact(readerBytes, page.getRetainedSizeInBytes()));
                    if (!sink.emitPage(page)) {
                        return false;
                    }
                }
            }
            finally {
                metrics.recordDiskBytesRead(reader.readDiskBytes());
                metrics.recordUnspillSince(startNanos, uncompressedBytes);
                context.setLatestMetrics(metrics.getMetrics());
            }
            return true;
        }
        finally {
            readBuffer.release();
        }
    }

    // Write the buffered pages to one run. The headroom ticket funds the writer, and the pages
    // stay charged until the run holds them. A page with a row too large for any ticket stays in
    // memory.
    private long spill(boolean reclaim)
    {
        return memory.spill(() -> {
            List<Page> pages = new ArrayList<>();
            // The ticket funds serde buffers for pages up to this size
            long maxPageBytes = DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
            long maxDecodedBytes = DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
            for (BufferedPage buffered : output.takeForSpill()) {
                List<Page> parts = splitForSpill(buffered.page());
                long pageBytes = max(maxPageBytes, maxSerializedBytes(buffered.page(), parts));
                if (pageBytes > maxPageBytes && minSpillWriteBytes(spillStorage, pageBytes) > memory.maxHeadroomTicketBytes()) {
                    output.keepInMemory(buffered);
                    continue;
                }
                maxPageBytes = pageBytes;
                for (Page part : parts) {
                    maxDecodedBytes = max(maxDecodedBytes, decodedBytes(part, true));
                    pages.add(part);
                }
            }
            if (pages.isEmpty()) {
                return output.spillEnded();
            }
            long startNanos = System.nanoTime();
            try (MaintenanceHeadroom.Ticket ticket = acquireSpillWriteHeadroom(spillStorage, memory, maxPageBytes);
                    SpillRunWriter writer = spillStorage.createRun(output.types(), spillWriterBufferBytes(spillStorage, ticket, maxPageBytes), context)) {
                pages.forEach(writer::append);
                SpillRunHandle run = writer.seal();
                runs.add(new SpilledRun(run, maxDecodedBytes));
                metrics.recordSpillSince(startNanos, run);
                if (reclaim) {
                    metrics.recordReclaim(context.control().reclaimPriority());
                }
                context.setLatestMetrics(metrics.getMetrics());
                pages.clear();
                return output.spillEnded();
            }
        });
    }

    // Every part keeps its own copy of a run's value, so splitting cannot reduce it
    static List<Page> splitForSpill(Page page)
    {
        return splitPage(page, DEFAULT_MAX_PAGE_SIZE_IN_BYTES, part -> decodedBytes(part, false));
    }

    // The size of the page once it is read back, which expands dictionaries but keeps runs. A page
    // within the split size can report a cheaper upper bound.
    private static long decodedBytes(Page page, boolean includeRuns)
    {
        long upperBound = decodedBytes(page, includeRuns, BatchCopy::maxExpandedSizeInBytes);
        if (upperBound <= DEFAULT_MAX_PAGE_SIZE_IN_BYTES) {
            return upperBound;
        }
        return decodedBytes(page, includeRuns, BatchCopy::expandedSizeInBytes);
    }

    private static long decodedBytes(Page page, boolean includeRuns, ToLongFunction<Block> expandedBytes)
    {
        long bytes = 0;
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            Block block = page.getBlock(channel);
            if (!(block instanceof RunLengthEncodedBlock run)) {
                bytes += expandedBytes.applyAsLong(block);
            }
            else if (includeRuns) {
                bytes += expandedBytes.applyAsLong(run.getValue());
            }
        }
        return bytes;
    }

    // Splitting does not divide a single row or count the value of a run, so a page can be written
    // larger than the split size. A buffered page is a compact copy, so nothing written for it is
    // larger than what it retains.
    private static long maxSerializedBytes(Page page, List<Page> parts)
    {
        long retainedBytes = page.getRetainedSizeInBytes();
        if (parts.size() == 1) {
            return MAX_HEADER_BYTES + retainedBytes;
        }
        long maxPartBytes = 0;
        for (Page part : parts) {
            // A dictionary also writes its ids
            long partBytes = decodedBytes(part, true) + (long) part.getPositionCount() * part.getChannelCount() * Integer.BYTES;
            maxPartBytes = max(maxPartBytes, partBytes);
        }
        return MAX_HEADER_BYTES + min(retainedBytes, maxPartBytes);
    }

    @Override
    public void close()
    {
        try (var closer = UncheckedCloser.create()) {
            closer.register(memory);
            closer.register(output::discardPages);
            for (SpilledRun run : runs) {
                closer.register(() -> spillStorage.deleteRun(run.handle()));
            }
        }
        finally {
            runs.clear();
        }
    }

    // A run, and the size of its largest page once it is read back
    private record SpilledRun(SpillRunHandle handle, long maxDecodedBytes) {}
}
