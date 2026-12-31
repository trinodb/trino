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

import io.airlift.slice.SizeOf;
import io.trino.array.LongBigArray;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.GroupByHash;
import io.trino.operator.UpdateMemory;
import io.trino.operator.Work;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.addExact;

/**
 * Numbers the rows of each hash partition, optionally keeping only the first
 * {@code maxRowsPerPartition} of each.
 */
// TODO: Work, UpdateMemory and pendingPageBytes are temporary glue for the V1 GroupByHash.
//  Drop them once a V2-native hash charges OperatorMemory itself.
final class PartitionedRowNumberOperator
        implements Operator, UpdateMemory
{
    private static final int BLOCK_SIZE = SizeOf.instanceSize(LongArrayBlock.class);

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation storage;
    private final int[] partitionChannels;
    private final List<Type> partitionTypes;
    private final List<Type> outputTypes;
    private final int maxRowsPerPartition;
    private final FlatHashStrategyCompiler hashStrategyCompiler;
    private final int[] inputChannels;

    @Nullable
    private GroupByHash groupByHash;
    @Nullable
    private LongBigArray partitionRowCount;
    @Nullable
    private PageBuilder selectedRowPageBuilder;
    private long pendingPageBytes;

    PartitionedRowNumberOperator(
            ExecutionContext context,
            int[] partitionChannels,
            List<Type> partitionTypes,
            List<Type> outputTypes,
            int maxRowsPerPartition,
            FlatHashStrategyCompiler hashStrategyCompiler)
    {
        this.context = context;
        this.memory = OperatorMemory.create(context);
        this.storage = memory.allocate("RowNumber");
        this.partitionChannels = partitionChannels;
        this.partitionTypes = partitionTypes;
        this.outputTypes = outputTypes;
        this.maxRowsPerPartition = maxRowsPerPartition;
        this.hashStrategyCompiler = hashStrategyCompiler;
        this.inputChannels = IntStream.range(0, outputTypes.size() - 1).toArray();
        this.partitionRowCount = new LongBigArray(0);
        this.selectedRowPageBuilder = maxRowsPerPartition > 0 ? new PageBuilder(outputTypes) : null;
    }

    @Override
    public long inputDemand(long downstream)
    {
        return maxRowsPerPartition > 0 ? Long.MAX_VALUE : downstream;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int rows = input.positionCount();
        if (rows == 0) {
            return true;
        }
        if (groupByHash == null) {
            groupByHash = createGroupByHash(
                    context.session(),
                    partitionTypes,
                    false,
                    10_000,
                    hashStrategyCompiler,
                    this);
        }

        // A batch over a stable page, or a region of one, is hashed without a copy
        Page stable = input.stablePage();
        Page page;
        if (stable != null) {
            page = stable;
        }
        else if (maxRowsPerPartition > 0) {
            // The rows it keeps are copied out within this call, and the hash retains no borrowed input
            page = new Page(rows, input.blocks(inputChannels));
        }
        else {
            // The emitted page carries these columns, which a consumer may keep, and the hash can
            // retain input blocks and dictionaries across pages, so detach borrowed batches once
            // under our memory reservation before processing.
            Batch.CopiedPage copied = input.retainFinalCopy(storage, currentBytes());
            page = copied.page();
            pendingPageBytes = copied.retainedBytes();
        }

        try {
            Work<int[]> work = groupByHash.getGroupIds(page.getColumns(partitionChannels));
            if (maxRowsPerPartition > 0) {
                // For borrowed input the hash's estimate includes the keys and group ids its work owns
                storage.set(currentBytes());
            }
            while (!work.process()) {
                context.waitForMemory();
            }
            int[] partitionIds = work.getResult();
            partitionRowCount.ensureCapacity(groupByHash.getGroupCount());
            // The hash does not count the group ids that getResult() hands over,
            // so this charges them until the rows are numbered
            storage.set(addExact(addExact(currentBytes(), pendingPageBytes), sizeOfIntArray(rows)));
            context.waitForMemory();
            if (maxRowsPerPartition > 0) {
                return emitSelectedRows(page, partitionIds, output);
            }
            return emitAllRows(page, partitionIds, output);
        }
        finally {
            pendingPageBytes = 0;
            if (groupByHash != null) {
                storage.set(currentBytes());
            }
        }
    }

    private boolean emitAllRows(Page page, int[] partitionIds, OperatorOutput output)
    {
        int rows = page.getPositionCount();
        long[] numbers = new long[rows];
        for (int position = 0; position < rows; position++) {
            int partitionId = partitionIds[position];
            long nextRowCount = partitionRowCount.get(partitionId) + 1;
            partitionRowCount.set(partitionId, nextRowCount);
            numbers[position] = nextRowCount;
        }
        storage.set(addExact(currentBytes(), pendingPageBytes));
        Block numberBlock = new LongArrayBlock(rows, Optional.empty(), numbers);
        Page result = page.appendColumn(numberBlock);
        long ownedBytes = BLOCK_SIZE + sizeOfLongArray(rows) + Page.getInstanceSizeInBytes(result.getChannelCount());
        return context.emitOwned(output, result, ownedBytes);
    }

    private boolean emitSelectedRows(Page page, int[] partitionIds, OperatorOutput output)
    {
        int rows = page.getPositionCount();
        int rowNumberChannel = outputTypes.size() - 1;
        for (int position = 0; position < rows; position++) {
            int partitionId = partitionIds[position];
            long rowCount = partitionRowCount.get(partitionId);
            if (rowCount == maxRowsPerPartition) {
                continue;
            }
            selectedRowPageBuilder.declarePosition();
            for (int channel = 0; channel < rowNumberChannel; channel++) {
                Block block = page.getBlock(channel);
                selectedRowPageBuilder.getBlockBuilder(channel).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
            }
            BIGINT.writeLong(selectedRowPageBuilder.getBlockBuilder(rowNumberChannel), rowCount + 1);
            partitionRowCount.set(partitionId, rowCount + 1);
        }
        if (selectedRowPageBuilder.isEmpty()) {
            return true;
        }
        Page result = selectedRowPageBuilder.build();
        selectedRowPageBuilder.reset();
        storage.set(currentBytes());
        return context.emitOwned(output, result);
    }

    @Override
    public boolean update()
    {
        storage.set(addExact(currentBytes(), pendingPageBytes));
        return !context.isWaitingForMemory();
    }

    // Without a limit, the hash reads input this operator already charged and may keep
    @Override
    public boolean isInputBorrowed()
    {
        return maxRowsPerPartition > 0;
    }

    private long currentBytes()
    {
        long bytes = groupByHash == null ? 0 : groupByHash.getEstimatedSize();
        if (partitionRowCount != null) {
            bytes = addExact(bytes, partitionRowCount.sizeOf());
        }
        if (selectedRowPageBuilder != null) {
            bytes = addExact(bytes, selectedRowPageBuilder.getRetainedSizeInBytes());
        }
        return bytes;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        groupByHash = null;
        partitionRowCount = null;
        selectedRowPageBuilder = null;
        pendingPageBytes = 0;
        storage.release();
    }

    @Override
    public void close()
    {
        groupByHash = null;
        partitionRowCount = null;
        selectedRowPageBuilder = null;
        pendingPageBytes = 0;
        memory.close();
    }
}
