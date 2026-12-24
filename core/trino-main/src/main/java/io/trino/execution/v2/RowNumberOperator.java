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
import io.airlift.slice.SizeOf;
import io.trino.array.LongBigArray;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.GroupByHash;
import io.trino.operator.Work;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.addExact;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

/**
 * Numbers rows globally or per hash partition, optionally capping each
 * partition at {@code maxRowsPerPartition} rows.
 */
public final class RowNumberOperator
        implements Operator
{
    private static final int BLOCK_SIZE = SizeOf.instanceSize(LongArrayBlock.class);

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> sourceTypes,
            List<Integer> partitionChannels,
            Optional<Integer> maxRowsPerPartition,
            FlatHashStrategyCompiler hashStrategyCompiler)
    {
        requireNonNull(sourceTypes, "sourceTypes is null");
        requireNonNull(partitionChannels, "partitionChannels is null");
        requireNonNull(maxRowsPerPartition, "maxRowsPerPartition is null");
        checkArgument(maxRowsPerPartition.isEmpty() || maxRowsPerPartition.get() > 0, "maxRowsPerPartition must be positive");
        requireNonNull(hashStrategyCompiler, "hashStrategyCompiler is null");

        if (partitionChannels.isEmpty()) {
            long maxRows = maxRowsPerPartition.map(Integer::longValue).orElse(Long.MAX_VALUE);
            return new OperatorFactory(operatorId, planNodeId, RowNumberOperator.class.getSimpleName(), context -> new RowNumberOperator(context, maxRows));
        }

        List<Type> types = ImmutableList.copyOf(sourceTypes);
        for (int channel : partitionChannels) {
            checkIndex(channel, types.size());
        }
        int[] partitions = Ints.toArray(partitionChannels);
        List<Type> partitionTypes = partitionChannels.stream().map(types::get).collect(toImmutableList());
        List<Type> outputTypes = ImmutableList.<Type>builder().addAll(types).add(BIGINT).build();
        int maxRows = maxRowsPerPartition.orElse(0);
        return new OperatorFactory(
                operatorId,
                planNodeId,
                RowNumberOperator.class.getSimpleName(),
                context -> new RowNumberOperator(new PartitionedRowNumber(context, partitions, partitionTypes, outputTypes, maxRows, hashStrategyCompiler)));
    }

    @Nullable
    private final PartitionedRowNumber partitioned;
    @Nullable
    private final OperatorMemory memory;
    @Nullable
    private final ReusableLongColumn numbers;
    private final long maxRows;
    private long rowNumber;

    private RowNumberOperator(ExecutionContext context, long maxRows)
    {
        this.partitioned = null;
        this.maxRows = maxRows;
        memory = OperatorMemory.create(context);
        numbers = new ReusableLongColumn(memory, "RowNumber");
    }

    private RowNumberOperator(PartitionedRowNumber partitioned)
    {
        this.partitioned = partitioned;
        this.memory = null;
        this.numbers = null;
        this.maxRows = 0;
    }

    @Override
    public long inputDemand(long downstream)
    {
        if (partitioned != null) {
            return partitioned.inputDemand(downstream);
        }
        if (maxRows == Long.MAX_VALUE) {
            return downstream;
        }
        return Math.min(maxRows - rowNumber, downstream);
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (partitioned != null) {
            return partitioned.process(input, output);
        }
        int rows = input.positionCount();
        if (rows == 0) {
            return rowNumber < maxRows;
        }
        long remaining = maxRows - rowNumber;
        if (remaining <= 0) {
            return false;
        }
        int count = (int) Math.min(rows, remaining);

        // Preserve the stable-page handoff without copying or charging input
        // blocks. Its consumer may keep the appended column after return.
        Page stable = input.stablePage();
        boolean reuse = false;
        try {
            long[] values = numbers.acquire(count, stable != null, input.channelCount());
            for (int position = 0; position < count; position++) {
                values[position] = ++rowNumber;
            }
            var block = new LongArrayBlock(count, Optional.empty(), values);
            boolean keepReading = rowNumber < maxRows;
            if (stable != null) {
                Page page = count == rows ? stable : stable.getRegion(0, count);
                return output.emitPage(page.appendColumn(block)) && keepReading;
            }
            Batch batch = count == rows ? input : input.select(positionsRange(0, count));
            reuse = output.emitFinal(batch.append(Batch.Column.fixed(block))) && keepReading;
            return reuse;
        }
        finally {
            numbers.release(reuse);
        }
    }

    @Override
    public void finish(OperatorOutput output)
    {
        if (partitioned != null) {
            partitioned.finish();
            return;
        }
        numbers.discard();
    }

    @Override
    public void close()
    {
        if (partitioned != null) {
            partitioned.close();
            return;
        }
        numbers.close();
        memory.close();
    }

    // TODO: Work, updateMemory() and pendingPageBytes are temporary glue for the V1 GroupByHash.
    //  Drop them once a V2-native hash charges OperatorMemory itself.
    private static final class PartitionedRowNumber
    {
        private final ExecutionContext context;
        private final OperatorMemory memory;
        private final OperatorMemory.Allocation storage;
        private final int[] partitionChannels;
        private final List<Type> partitionTypes;
        private final List<Type> outputTypes;
        private final int maxRowsPerPartition;
        private final FlatHashStrategyCompiler hashStrategyCompiler;

        @Nullable
        private GroupByHash groupByHash;
        @Nullable
        private LongBigArray partitionRowCount;
        @Nullable
        private PageBuilder selectedRowPageBuilder;
        private long pendingPageBytes;

        private PartitionedRowNumber(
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
            this.partitionRowCount = new LongBigArray(0);
            this.selectedRowPageBuilder = maxRowsPerPartition > 0 ? new PageBuilder(outputTypes) : null;
        }

        private long inputDemand(long downstream)
        {
            return maxRowsPerPartition > 0 ? Long.MAX_VALUE : downstream;
        }

        private boolean process(Batch input, OperatorOutput output)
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
                        this::updateMemory);
            }

            // A batch over a stable page, or a region of one, is hashed without a copy
            Page stable = input.stablePage();
            Page page;
            if (stable != null) {
                page = stable;
            }
            else {
                // GroupByHash can retain input blocks and dictionaries across pages, so detach
                // borrowed batches once under our memory reservation before processing.
                // Without a per-partition limit the emitted page carries these columns too,
                // which a consumer may keep, so unlike DistinctLimitOperator this cannot hash
                // borrowed input with isInputBorrowed().
                Batch.CopiedPage copied = input.retainFinalCopy(storage, currentBytes());
                page = copied.page();
                pendingPageBytes = copied.retainedBytes();
            }

            try {
                Work<int[]> work = groupByHash.getGroupIds(page.getColumns(partitionChannels));
                while (!work.process()) {
                    context.waitForMemory();
                }
                int[] partitionIds = work.getResult();
                partitionRowCount.ensureCapacity(groupByHash.getGroupCount());
                storage.set(addExact(currentBytes(), pendingPageBytes));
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
            pendingPageBytes = 0;
            storage.set(currentBytes());
            return context.emitOwned(output, result);
        }

        private boolean updateMemory()
        {
            storage.set(addExact(currentBytes(), pendingPageBytes));
            return !context.isWaitingForMemory();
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

        private void finish()
        {
            groupByHash = null;
            partitionRowCount = null;
            selectedRowPageBuilder = null;
            pendingPageBytes = 0;
            storage.release();
        }

        private void close()
        {
            groupByHash = null;
            partitionRowCount = null;
            selectedRowPageBuilder = null;
            pendingPageBytes = 0;
            memory.close();
        }
    }
}
