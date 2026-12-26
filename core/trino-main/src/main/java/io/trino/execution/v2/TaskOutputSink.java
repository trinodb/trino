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
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.Session;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import javax.crypto.SecretKey;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.Future;
import java.util.function.Function;

import static io.trino.SystemSessionProperties.getFilterAndProjectMinOutputPageRowCount;
import static io.trino.SystemSessionProperties.getFilterAndProjectMinOutputPageSize;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.buffer.PageSplitterUtil.splitAndSerializePage;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

/**
 * Serializes pages into an output buffer that routes them itself, such as a
 * single, broadcast or arbitrary buffer. A borrowed batch loads only the output
 * columns, and small batches are copied and published together, as late as
 * possible: when enough rows accumulate, before the source waits for its next
 * page, or at finish. A sink that does not coalesce publishes every page as it
 * arrives, as stock does.
 */
final class TaskOutputSink
        implements Sink
{
    static EndpointFactory<Sink> createFactory(
            int operatorId,
            PlanNodeId planNodeId,
            OutputBuffer outputBuffer,
            Function<Page, Page> pagePreprocessor,
            Optional<List<Integer>> outputChannels,
            List<Type> outputTypes,
            PagesSerdeFactory serdeFactory,
            Optional<SecretKey> encryptionKey)
    {
        return createFactory(operatorId, planNodeId, outputBuffer, pagePreprocessor, outputChannels, outputTypes, serdeFactory, encryptionKey, true);
    }

    static EndpointFactory<Sink> createFactory(
            int operatorId,
            PlanNodeId planNodeId,
            OutputBuffer outputBuffer,
            Function<Page, Page> pagePreprocessor,
            Optional<List<Integer>> outputChannels,
            List<Type> outputTypes,
            PagesSerdeFactory serdeFactory,
            Optional<SecretKey> encryptionKey,
            boolean coalesce)
    {
        requireNonNull(outputBuffer, "outputBuffer is null");
        requireNonNull(pagePreprocessor, "pagePreprocessor is null");
        requireNonNull(serdeFactory, "serdeFactory is null");
        requireNonNull(encryptionKey, "encryptionKey is null");
        Optional<int[]> channels = outputChannels.map(Ints::toArray);
        List<Type> types = ImmutableList.copyOf(outputTypes);
        return new EndpointFactory<>(
                operatorId,
                planNodeId,
                TaskOutputSink.class.getSimpleName(),
                context -> new TaskOutputSink(context, outputBuffer, pagePreprocessor, channels.orElse(null), types, serdeFactory, encryptionKey, coalesce));
    }

    private final ExecutionContext context;
    private final OutputBuffer outputBuffer;
    private final Function<Page, Page> pagePreprocessor;
    // The preprocessor's selection, so a batch loads only the output columns
    @Nullable
    private final int[] outputChannels;
    private final List<Type> outputTypes;
    private final long minPageSizeInBytes;
    private final int minRowCount;
    private final PagesSerdeFactory serdeFactory;
    private final Optional<SecretKey> encryptionKey;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation pendingMemory;
    // Created for the first row, so a driver without output allocates nothing
    @Nullable
    private PageSerializer serializer;
    // Copies of small batches not yet published, dropped after each publish
    @Nullable
    private PageBuilder pending;

    private TaskOutputSink(
            ExecutionContext context,
            OutputBuffer outputBuffer,
            Function<Page, Page> pagePreprocessor,
            @Nullable int[] outputChannels,
            List<Type> outputTypes,
            PagesSerdeFactory serdeFactory,
            Optional<SecretKey> encryptionKey,
            boolean coalesce)
    {
        this.context = requireNonNull(context, "context is null");
        this.outputBuffer = outputBuffer;
        this.pagePreprocessor = pagePreprocessor;
        this.outputChannels = outputChannels;
        this.outputTypes = outputTypes;
        this.serdeFactory = serdeFactory;
        this.encryptionKey = encryptionKey;
        Session session = context.session();
        minPageSizeInBytes = getFilterAndProjectMinOutputPageSize(session).toBytes();
        // Without coalescing, every page is large enough to publish on its own
        minRowCount = coalesce ? getFilterAndProjectMinOutputPageRowCount(session) : 0;
        memory = OperatorMemory.create(context);
        pendingMemory = memory.allocate("pending");
    }

    @Override
    public boolean emit(Batch input)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        // Wait before loading, and never take rows while the buffer is over its limit
        awaitCredit();
        Page page = load(input, outputChannels, pagePreprocessor);
        if (page.getPositionCount() >= minRowCount || page.getSizeInBytes() >= minPageSizeInBytes) {
            publishPending();
            publish(page);
            return true;
        }
        append(page);
        if (pending.isFull() || (outputTypes.isEmpty() && pending.getPositionCount() >= MAX_BATCH_SIZE)) {
            publishPending();
        }
        return true;
    }

    @Override
    public void flush()
    {
        // The source is about to wait, so make the rows it delivered readable
        publishPending();
    }

    @Override
    public void awaitCapacity(Runnable beforeWait)
    {
        awaitCredit(beforeWait);
    }

    @Override
    public void finish()
    {
        publishPending();
        // The driver is not finished while the buffer is over its limit
        awaitCredit();
    }

    @Override
    public void close()
    {
        // A failed or canceled driver never publishes its pending rows
        pending = null;
        serializer = null;
        context.localMemoryContext().setBytes(0);
        memory.close();
    }

    // Borrowed blocks in the output layout, valid only during this call
    // TODO: Move the output-channel branch to Batch, beside blocks(), as a borrowed page
    //  of selected channels
    static Page load(Batch input, @Nullable int[] outputChannels, Function<Page, Page> pagePreprocessor)
    {
        int channelCount = input.channelCount();
        if (outputChannels != null) {
            // Validate the entire layout before a loader can fail
            for (int channel : outputChannels) {
                checkIndex(channel, channelCount);
            }
            return new Page(input.positionCount(), input.blocks(outputChannels));
        }

        Block[] blocks = new Block[channelCount];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = input.block(channel);
        }
        return pagePreprocessor.apply(new Page(input.positionCount(), blocks));
    }

    private void append(Page page)
    {
        if (pending == null) {
            pending = new PageBuilder(outputTypes);
        }
        long reserved = pending.getRetainedSizeInBytes() + page.getSizeInBytes();
        pendingMemory.reserve(reserved);

        append(pending, page);

        // Expanding a compact block or growing the builder can exceed the reservation
        long retained = pending.getRetainedSizeInBytes();
        pendingMemory.set(retained);
        if (retained > reserved) {
            context.waitForMemory();
        }
    }

    static void append(PageBuilder builder, Page page)
    {
        builder.declarePositions(page.getPositionCount());
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            Block block = page.getBlock(channel);
            builder.getBlockBuilder(channel).appendBlockRange(block, 0, block.getPositionCount());
        }
    }

    private void publishPending()
    {
        if (pending == null) {
            return;
        }
        Page page = pending.build();
        pending = null;
        // The rows stay charged until the buffer holds their serialized form
        publish(page);
        pendingMemory.release();
    }

    private void publish(Page page)
    {
        awaitCredit();
        context.waitForMemory();

        if (serializer == null) {
            serializer = serdeFactory.createSerializer(encryptionKey);
        }
        splitAndSerializePage(page, serializer, serializedPage -> outputBuffer.enqueue(ImmutableList.of(serializedPage)));

        // The V1 serializer keeps its buffers across pages and reports their size only after it
        // writes, so record that size on the driver's memory context, as stock does, beside the
        // OperatorMemory of the pending rows. The next publish waits for memory first.
        context.localMemoryContext().setBytes(serializer.getRetainedSizeInBytes());
        context.recordOutput(page.getSizeInBytes(), page.getPositionCount());
        context.setLatestMetrics(serializer.getMetrics());
    }

    private void awaitCredit()
    {
        awaitCredit(() -> {});
    }

    private void awaitCredit(Runnable beforeWait)
    {
        awaitCredit(context, outputBuffer, beforeWait);
    }

    // Wait until the output buffer has room, calling beforeWait before each wait
    static void awaitCredit(ExecutionContext context, OutputBuffer outputBuffer, Runnable beforeWait)
    {
        while (true) {
            ListenableFuture<Void> full = outputBuffer.isFull();
            if (!full.isDone()) {
                beforeWait.run();
                // the buffer also blocks while the memory pool does, which says nothing about its readers
                if (outputBuffer.getStatus().overutilized()) {
                    context.taskContext().outputBufferFull();
                }
                context.await(full, OUTPUT);
                continue;
            }
            if (full.state() != Future.State.SUCCESS) {
                context.await(full, OUTPUT);
            }
            return;
        }
    }
}
