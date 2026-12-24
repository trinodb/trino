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
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

/**
 * Numbers all rows as one partition, optionally stopping after {@code maxRows}.
 * {@link PartitionedRowNumberOperator} numbers the rows of each hash partition.
 */
public final class RowNumberOperator
        implements Operator
{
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
                context -> new PartitionedRowNumberOperator(context, partitions, partitionTypes, outputTypes, maxRows, hashStrategyCompiler));
    }

    private final OperatorMemory memory;
    private final ReusableLongColumn numbers;
    private final long maxRows;
    private long rowNumber;

    private RowNumberOperator(ExecutionContext context, long maxRows)
    {
        this.maxRows = maxRows;
        memory = OperatorMemory.create(context);
        numbers = new ReusableLongColumn(memory, "RowNumber");
    }

    @Override
    public long inputDemand(long downstream)
    {
        if (maxRows == Long.MAX_VALUE) {
            return downstream;
        }
        return Math.min(maxRows - rowNumber, downstream);
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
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
        numbers.discard();
    }

    @Override
    public void close()
    {
        numbers.close();
        memory.close();
    }
}
