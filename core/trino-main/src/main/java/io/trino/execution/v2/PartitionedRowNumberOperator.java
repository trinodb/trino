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
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;

import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static io.trino.operator.project.SelectedPositions.positionsList;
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
    // Only with a limit per partition
    @Nullable
    private final ReusableLongColumn rowNumbers;
    private final int[] partitionChannels;
    private final List<Type> partitionTypes;
    private final int maxRowsPerPartition;
    private final FlatHashStrategyCompiler hashStrategyCompiler;

    @Nullable
    private GroupByHash groupByHash;
    @Nullable
    private LongBigArray partitionRowCount;
    private long pendingPageBytes;

    PartitionedRowNumberOperator(
            ExecutionContext context,
            int[] partitionChannels,
            List<Type> partitionTypes,
            int maxRowsPerPartition,
            FlatHashStrategyCompiler hashStrategyCompiler)
    {
        this.context = context;
        this.memory = OperatorMemory.create(context);
        this.storage = memory.allocate("RowNumber");
        this.rowNumbers = maxRowsPerPartition > 0 ? new ReusableLongColumn(memory, "RowNumber values") : null;
        this.partitionChannels = partitionChannels;
        this.partitionTypes = partitionTypes;
        this.maxRowsPerPartition = maxRowsPerPartition;
        this.hashStrategyCompiler = hashStrategyCompiler;
        this.partitionRowCount = new LongBigArray(0);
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
            // Only the partition keys are read, in place, and the hash retains no borrowed input
            page = null;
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
            Work<int[]> work = groupByHash.getGroupIds(page != null ? page.getColumns(partitionChannels) : new Page(rows, input.blocks(partitionChannels)));
            if (maxRowsPerPartition > 0) {
                // For borrowed input the hash's estimate includes the keys and group ids its work owns
                storage.set(currentBytes());
            }
            while (!work.process()) {
                context.waitForMemory();
            }
            int[] partitionIds = work.getResult();
            partitionRowCount.ensureCapacity(groupByHash.getGroupCount());
            // The hash does not count the group ids that getResult() hands over, so this charges them
            // until the rows are numbered, or delivered when the selected positions reuse the array
            storage.set(addExact(addExact(currentBytes(), pendingPageBytes), sizeOfIntArray(rows)));
            context.waitForMemory();
            if (maxRowsPerPartition > 0) {
                return emitSelectedRows(input, stable, partitionIds, output);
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

    private boolean emitSelectedRows(Batch input, @Nullable Page stable, int[] partitionIds, OperatorOutput output)
    {
        int rows = input.positionCount();
        // Allocate and charge row numbers only if some partition has room
        int position = 0;
        while (position < rows && partitionRowCount.get(partitionIds[position]) == maxRowsPerPartition) {
            position++;
        }
        if (position == rows) {
            return true;
        }

        boolean reuse = false;
        try {
            long[] values = rowNumbers.acquire(rows, stable != null, input.channelCount());
            // The selected positions overwrite the group ids already read, and stay charged as group ids
            int[] positions = partitionIds;
            int selected = 0;
            for (; position < rows; position++) {
                int partitionId = partitionIds[position];
                long rowCount = partitionRowCount.get(partitionId);
                if (rowCount == maxRowsPerPartition) {
                    continue;
                }
                partitionRowCount.set(partitionId, rowCount + 1);
                positions[selected] = position;
                values[selected] = rowCount + 1;
                selected++;
            }

            Block numberBlock = new LongArrayBlock(selected, Optional.empty(), values);
            Batch batch = input;
            if (selected < rows) {
                batch = input.select(positionsList(positions, 0, selected));
            }
            else {
                // The group ids are no longer needed
                storage.set(currentBytes());
                if (stable != null) {
                    // A stable page goes on as one. Its consumer may keep the appended column after return.
                    return output.emitPage(stable.appendColumn(numberBlock));
                }
            }
            boolean more = output.emitFinal(batch.append(Batch.Column.fixed(numberBlock)));
            reuse = more && stable == null;
            return more;
        }
        finally {
            rowNumbers.release(reuse);
        }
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
        return bytes;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        groupByHash = null;
        partitionRowCount = null;
        pendingPageBytes = 0;
        storage.release();
        if (rowNumbers != null) {
            rowNumbers.discard();
        }
    }

    @Override
    public void close()
    {
        groupByHash = null;
        partitionRowCount = null;
        pendingPageBytes = 0;
        if (rowNumbers != null) {
            rowNumbers.close();
        }
        memory.close();
    }
}
