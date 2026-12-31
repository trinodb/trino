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

import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.operator.output.DriverBloomFilter;
import io.trino.operator.output.PagePartitioner;
import io.trino.operator.output.PagePartitionerPool;
import io.trino.operator.output.PartitionedOutputBloomFilter;
import io.trino.operator.output.PartitionedOutputOperator.PartitionedOutputInfo;
import io.trino.operator.output.SkewedPartitionFunction;
import io.trino.operator.output.SkewedPartitionRebalancer;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.Sets.newIdentityHashSet;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

/**
 * Routes rows to the partitions of the output buffer. The drivers of a pipeline
 * share a pool of partitioners, which buffer rows per partition across drivers.
 * Rows still buffered when the last driver returns its partitioner are flushed
 * when the factory closes, so the pipeline must close its sink factory before
 * the task can declare that no more pages will be added.
 * <p>
 * A borrowed batch loads only the output columns and is partitioned within the call.
 * The partitioner's appenders copy flat values, but keep a dictionary or a run-length
 * value they receive until their partition flushes, so the sink first replaces those
 * with owned copies, inside row fields as well. Only a reader dictionary the batch marks
 * stable reaches the partitioner as it is, so the partitions stay dictionary encoded
 * across calls. The sink charges it from its first lend until it returns the partitioner,
 * which flushes or flattens every dictionary it keeps. When a dictionary changes, the
 * partitioner can also seal the rows buffered under it into a local dictionary, which copies
 * the entries they use. A connector can lend a new dictionary on every page, so once the
 * lent dictionaries reach the partitioning buffer size, the sink copies any other. It always
 * copies a dictionary of rows, since a returned partitioner can still keep the dictionaries
 * of its row fields. No other reader storage outlives the call.
 */
final class PartitionedOutputSink
        implements Sink
{
    private static final int[] SINGLE_POSITION = {0};

    static EndpointFactory<Sink> createFactory(
            int operatorId,
            PlanNodeId planNodeId,
            OutputBuffer outputBuffer,
            Function<Page, Page> pagePreprocessor,
            List<Integer> outputChannels,
            PagePartitionerPool partitioners,
            Supplier<ListenableFuture<Void>> partitionerMemory,
            DataSize maxLentDictionaries,
            Optional<SkewedPartitionRebalancer> rebalancer,
            Supplier<PartitionedOutputInfo> infoSupplier,
            Optional<PartitionedOutputBloomFilter> bloomFilter)
    {
        requireNonNull(outputBuffer, "outputBuffer is null");
        requireNonNull(pagePreprocessor, "pagePreprocessor is null");
        requireNonNull(partitioners, "partitioners is null");
        requireNonNull(partitionerMemory, "partitionerMemory is null");
        requireNonNull(rebalancer, "rebalancer is null");
        requireNonNull(infoSupplier, "infoSupplier is null");
        requireNonNull(bloomFilter, "bloomFilter is null");
        int[] channels = Ints.toArray(outputChannels);
        long maxLentBytes = maxLentDictionaries.toBytes();
        return new EndpointFactory<>(
                operatorId,
                planNodeId,
                PartitionedOutputSink.class.getSimpleName(),
                context -> new PartitionedOutputSink(context, outputBuffer, pagePreprocessor, channels, partitioners, partitionerMemory, maxLentBytes, rebalancer.orElse(null), infoSupplier, bloomFilter),
                () -> {
                    bloomFilter.ifPresent(PartitionedOutputBloomFilter::noMoreOperators);
                    partitioners.close();
                });
    }

    private final ExecutionContext context;
    private final PagePartitioner.OutputRecorder outputRecorder;
    private final OutputBuffer outputBuffer;
    private final Function<Page, Page> pagePreprocessor;
    // The preprocessor's selection, so a batch loads only the output columns
    private final int[] outputChannels;
    private final PagePartitionerPool partitioners;
    private final Supplier<ListenableFuture<Void>> partitionerMemory;
    private final OperatorMemory memory;
    // The copies that replace borrowed dictionaries and run-length values, during one call
    private final OperatorMemory.Allocation copies;
    // The stable dictionaries the partitioner may keep, by identity, until it returns to the pool
    private final Set<ValueBlock> lent = newIdentityHashSet();
    private final OperatorMemory.Allocation lentDictionaries;
    private final long maxLentBytes;
    // Spreads the skewed partitions of scaled writers over more tasks
    @Nullable
    private final SkewedPartitionRebalancer rebalancer;
    // Drops rows no build row of the join reading the output matches, when the query uses Bloom filters
    @Nullable
    private final DriverBloomFilter bloomFilter;
    private final Consumer<ListenableFuture<Void>> blockOnBloomFilter;
    // Held from binding until finish or close returns it to the pool
    @Nullable
    private PagePartitioner partitioner;

    private PartitionedOutputSink(
            ExecutionContext context,
            OutputBuffer outputBuffer,
            Function<Page, Page> pagePreprocessor,
            int[] outputChannels,
            PagePartitionerPool partitioners,
            Supplier<ListenableFuture<Void>> partitionerMemory,
            long maxLentBytes,
            @Nullable SkewedPartitionRebalancer rebalancer,
            Supplier<PartitionedOutputInfo> infoSupplier,
            Optional<PartitionedOutputBloomFilter> bloomFilter)
    {
        this.context = requireNonNull(context, "context is null");
        this.outputRecorder = this.context::recordOutput;
        this.outputBuffer = outputBuffer;
        this.pagePreprocessor = pagePreprocessor;
        this.outputChannels = outputChannels;
        this.partitioners = partitioners;
        this.partitionerMemory = partitionerMemory;
        this.maxLentBytes = maxLentBytes;
        this.rebalancer = rebalancer;
        memory = OperatorMemory.create(context);
        copies = memory.allocate("copies");
        lentDictionaries = memory.allocate("lent dictionaries");
        // The drivers share the partitioners, so the pipeline reports them once
        context.setPipelineOperatorInfoSupplier(infoSupplier);
        context.setPipelineOperatorMetricsSupplier(partitioners::getCloseMetrics);
        // Take the partitioner while the factory is open, so closing the pool waits for its return
        this.partitioner = partitioners.poll();
        this.blockOnBloomFilter = future -> context.await(future, OUTPUT);
        this.bloomFilter = bloomFilter.map(PartitionedOutputBloomFilter::createDriverFilter).orElse(null);
    }

    private boolean emitStable(Page page)
    {
        checkState(partitioner != null, "Sink is finished");
        if (page.getPositionCount() == 0) {
            return true;
        }
        awaitBeforePartition();

        Page output = pagePreprocessor.apply(page);
        partition(output);
        rebalance(output);
        context.setLatestMetrics(partitioner.getMetrics());
        return true;
    }

    @Override
    public boolean emit(Batch input)
    {
        checkState(partitioner != null, "Sink is finished");
        if (input.positionCount() == 0) {
            return true;
        }
        // A page its producer never reuses takes the page path, as before
        Page stable = input.stablePage();
        if (stable != null) {
            return emitStable(stable);
        }
        // Wait before loading, and never take rows while the buffer is over its limit
        awaitBeforePartition();

        try {
            Page page = own(input, TaskOutputSink.load(input, outputChannels, pagePreprocessor), sources(input));
            partition(page);
            rebalance(page);
        }
        finally {
            // Residual: a partition that has not flushed still holds an owned dictionary copy,
            // which the partitioner's appender leaves out of its retained size, as on stock
            copies.release();
        }
        context.setLatestMetrics(partitioner.getMetrics());
        return true;
    }

    @Override
    public void awaitCapacity(Runnable beforeWait)
    {
        awaitCredit(beforeWait);
    }

    @Override
    public void finish()
    {
        release();
        // The driver is not finished while the buffer is over its limit
        awaitCredit();
    }

    @Override
    public void close()
    {
        // A failed or canceled driver still returns its partitioner, so the pool can close
        try (DriverBloomFilter _ = bloomFilter; OperatorMemory _ = memory) {
            release();
        }
    }

    private void partition(Page page)
    {
        if (bloomFilter == null) {
            partitioner.partitionPage(page, outputRecorder);
        }
        else {
            bloomFilter.partitionPage(partitioner, page, outputRecorder);
        }
    }

    // The batch slot each loaded column reads
    private int[] sources(Batch input)
    {
        int[] sources = new int[outputChannels.length];
        for (int channel = 0; channel < sources.length; channel++) {
            sources[channel] = input.sourceChannel(outputChannels[channel]);
        }
        return sources;
    }

    // Flat blocks stay borrowed, since the appenders copy them during the call
    private Page own(Batch input, Page page, int[] sources)
    {
        var owner = new Owner(page.getPositionCount());
        Block[] blocks = new Block[page.getChannelCount()];
        for (int channel = 0; channel < blocks.length; channel++) {
            // A batch takes a separate view of a selected column for each output channel,
            // but channels that read the same slot hold the same data. Copy it once.
            int previous = 0;
            while (previous < channel && sources[previous] != sources[channel]) {
                previous++;
            }
            Block block = page.getBlock(channel);
            if (previous < channel) {
                blocks[channel] = blocks[previous];
            }
            else if (block instanceof DictionaryBlock dictionary && input.isStableDictionary(outputChannels[channel], dictionary) && tryLend(dictionary.getDictionary())) {
                blocks[channel] = block;
            }
            else {
                blocks[channel] = owner.own(block);
            }
        }
        owner.finish();
        return new Page(page.getPositionCount(), blocks);
    }

    // The appenders copy the ids during the call, and keep only the dictionary. Otherwise the caller copies.
    private boolean tryLend(ValueBlock dictionary)
    {
        // Returned to the pool, the partitioner can still keep the dictionaries of row fields
        if (dictionary instanceof RowBlock) {
            return false;
        }
        if (lent.contains(dictionary)) {
            return true;
        }
        long bytes = addExact(lentDictionaries.bytes(), dictionary.getRetainedSizeInBytes());
        if (bytes > maxLentBytes) {
            return false;
        }
        lent.add(dictionary);
        lentDictionaries.reserve(bytes);
        return true;
    }

    // TODO: Temporary glue for the V1 PagePartitioner, whose PositionsAppenders keep a borrowed
    //  dictionary or run-length value until their partition flushes. Drop it once the partitioner
    //  copies or charges what it keeps.
    private final class Owner
    {
        private final int positionCount;
        // The retained size of the copies
        private long bytes;
        // Each position of this page in order, allocated only to compact a dictionary
        @Nullable
        private int[] positions;
        private long scratch;
        private boolean copied;
        // Each borrowed block replaced so far, by identity, allocated only on the first copy.
        // A column can also be a row field, as the same block, and is copied once.
        @Nullable
        private Map<Block, Block> owned;

        private Owner(int positionCount)
        {
            this.positionCount = positionCount;
        }

        private Block own(Block block)
        {
            Block result = owned == null ? null : owned.get(block);
            if (result != null) {
                return result;
            }
            result = switch (block) {
                case RowBlock row -> ownFields(row);
                case ValueBlock value -> value;
                // Either may nest more dictionaries or run-length values
                case DictionaryBlock _, RunLengthEncodedBlock _ -> copy(block);
            };
            if (result != block) {
                if (owned == null) {
                    owned = new IdentityHashMap<>();
                }
                owned.put(block, result);
            }
            return result;
        }

        private Block ownFields(RowBlock row)
        {
            List<Block> fields = row.getFieldBlocks();
            Block[] owned = null;
            for (int i = 0; i < fields.size(); i++) {
                Block field = fields.get(i);
                Block result = own(field);
                if (result != field) {
                    if (owned == null) {
                        owned = fields.toArray(Block[]::new);
                    }
                    owned[i] = result;
                }
            }
            if (owned == null) {
                return row;
            }
            RowBlock projection = row.createProjection(owned);
            // A row with an offset gets a new null mask
            long[] valueIsValid = projection.getRawValueIsValid();
            if (valueIsValid != null && valueIsValid != row.getRawValueIsValid()) {
                charge(sizeOf(valueIsValid));
            }
            return projection;
        }

        // Charge each copy until the call returns, as a detached copy is charged.
        // Never copyRegion or getSingleValueBlock, which can return the receiver or share its children.
        private Block copy(Block block)
        {
            copied = true;
            if (block instanceof RunLengthEncodedBlock rle) {
                reserve(estimate(block));
                Block value = BatchCopy.copy(rle.getValue(), SINGLE_POSITION, 0, 1);
                return charge(RunLengthEncodedBlock.create(value, positionCount));
            }
            DictionaryBlock dictionary = (DictionaryBlock) block;
            if (isSelection(dictionary)) {
                // A view of the selected rows of a flat column. Copy those rows as they are.
                reserve(estimate(block));
                return charge(BatchCopy.copy(dictionary.getDictionary(), dictionary.getRawIds(), dictionary.getRawIdsOffset(), positionCount));
            }
            if (BatchCopy.isVariableWidthDictionary(dictionary, positionCount)) {
                // Compacts the referenced entries, and waits for memory between its steps
                return charge(BatchCopy.copyDictionary(dictionary, positionsRange(0, positionCount), addExact(bytes, scratch), copies::setAndWait));
            }
            if (positions == null) {
                long size = sizeOfIntArray(positionCount);
                reserve(size);
                positions = new int[positionCount];
                for (int position = 0; position < positionCount; position++) {
                    positions[position] = position;
                }
                scratch = size;
            }
            reserve(estimate(block));
            return charge(BatchCopy.copy(dictionary, positions, 0, positionCount));
        }

        private long estimate(Block block)
        {
            return BatchCopy.payloadBytes(block, positionsRange(0, positionCount), true);
        }

        private boolean isSelection(DictionaryBlock dictionary)
        {
            int[] ids = dictionary.getRawIds();
            int offset = dictionary.getRawIdsOffset();
            for (int i = 1; i < positionCount; i++) {
                if (ids[offset + i - 1] >= ids[offset + i]) {
                    return false;
                }
            }
            return true;
        }

        private void reserve(long estimate)
        {
            copies.reserve(addExact(addExact(bytes, scratch), estimate));
        }

        private Block charge(Block copy)
        {
            charge(copy.getRetainedSizeInBytes());
            return copy;
        }

        private void charge(long size)
        {
            bytes = addExact(bytes, size);
            copies.setAndWait(addExact(bytes, scratch));
        }

        // The partitioner reads the copies, so their charge alone remains
        private void finish()
        {
            if (copied) {
                positions = null;
                scratch = 0;
                copies.setAndWait(bytes);
            }
        }
    }

    // As on the stock engine, count the rows of each partition, and rebalance only while the
    // buffer is full, which shows the writer tasks downstream are falling behind
    private void rebalance(Page page)
    {
        if (rebalancer == null) {
            return;
        }
        rebalancer.addDataProcessed(page.getSizeInBytes());
        ((SkewedPartitionFunction) partitioner.getPartitionFunction()).flushPartitionRowCountToRebalancer();
        if (!outputBuffer.isFull().isDone()) {
            rebalancer.rebalance();
        }
    }

    private void release()
    {
        PagePartitioner partitioner = this.partitioner;
        if (partitioner == null) {
            return;
        }
        this.partitioner = null;
        try {
            if (bloomFilter != null) {
                bloomFilter.finish(partitioner);
            }
            Metrics metrics = partitioners.release(partitioner, outputRecorder);
            context.setLatestMetrics(bloomFilter == null ? metrics : bloomFilter.addMetrics(metrics));
        }
        finally {
            // Returned to the pool, or closed after a failure, the partitioner keeps no lent dictionary
            lent.clear();
            lentDictionaries.release();
        }
    }

    private void awaitBeforePartition()
    {
        if (bloomFilter != null) {
            // Holds no rows back once the filter arrived or its window ended
            bloomFilter.await(context.timeoutExecutor(), blockOnBloomFilter);
        }
        while (true) {
            if (context.pauseIfOverBudget(() -> {})) {
                continue;
            }
            ListenableFuture<Void> partitionerBlocked = partitionerMemory.get();
            if (partitionerBlocked.state() != Future.State.SUCCESS) {
                context.waitForMemory(partitionerBlocked);
                continue;
            }
            ListenableFuture<Void> full = outputBuffer.isFull();
            if (full.state() != Future.State.SUCCESS) {
                // the buffer also blocks while the memory pool does, which says nothing about its readers
                if (!full.isDone() && outputBuffer.getStatus().overutilized()) {
                    context.taskContext().outputBufferFull();
                }
                context.await(full, OUTPUT);
                continue;
            }
            ListenableFuture<Void> operatorBlocked = context.memoryBlockedFuture();
            if (operatorBlocked.state() != Future.State.SUCCESS) {
                context.waitForMemory(operatorBlocked);
                continue;
            }
            // Not blocked, but waiting on the done future still checks for a stop
            context.waitForMemory(operatorBlocked);
            return;
        }
    }

    private void awaitCredit()
    {
        awaitCredit(() -> {});
    }

    private void awaitCredit(Runnable beforeWait)
    {
        TaskOutputSink.awaitCredit(context, outputBuffer, beforeWait);
    }
}
