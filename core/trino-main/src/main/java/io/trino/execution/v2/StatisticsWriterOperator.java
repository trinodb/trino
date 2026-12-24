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
import io.trino.operator.StatisticsWriterOperator.StatisticsWriter;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.StatisticAggregationsDescriptor;
import jakarta.annotation.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.stream.Stream;

import static io.trino.operator.ComputedStatisticsPages.getRowCount;
import static io.trino.operator.ComputedStatisticsPages.readComputedStatistics;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;

/// Collects the statistics ANALYZE computed, one entry for each input row, then
/// passes them to the connector once input completes. Emits the analyzed row
/// count when the connector collects one, and null otherwise.
public final class StatisticsWriterOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            StatisticsWriter statisticsWriter,
            boolean rowCountEnabled,
            StatisticAggregationsDescriptor<Integer> descriptor)
    {
        requireNonNull(statisticsWriter, "statisticsWriter is null");
        requireNonNull(descriptor, "descriptor is null");
        return new OperatorFactory(
                operatorId,
                planNodeId,
                StatisticsWriterOperator.class.getSimpleName(),
                context -> new StatisticsWriterOperator(context, statisticsWriter, rowCountEnabled, descriptor));
    }

    private final ExecutionContext context;
    private final StatisticsWriter statisticsWriter;
    private final boolean rowCountEnabled;
    private final StatisticAggregationsDescriptor<Integer> descriptor;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation collected;
    @Nullable
    private ImmutableList.Builder<ComputedStatistics> statistics = ImmutableList.builder();
    private long statisticsBytes;

    private StatisticsWriterOperator(ExecutionContext context, StatisticsWriter statisticsWriter, boolean rowCountEnabled, StatisticAggregationsDescriptor<Integer> descriptor)
    {
        this.context = requireNonNull(context, "context is null");
        this.statisticsWriter = statisticsWriter;
        this.rowCountEnabled = rowCountEnabled;
        this.descriptor = descriptor;
        this.memory = OperatorMemory.create(context);
        this.collected = memory.allocate(StatisticsWriterOperator.class.getSimpleName());
    }

    @Override
    public long inputDemand(long downstream)
    {
        // The connector receives the statistics of every row at once
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        Block[] blocks = new Block[input.channelCount()];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = input.block(channel);
        }
        Page page = new Page(input.positionCount(), blocks);
        // Each entry copies its values, so it keeps no view of the input
        for (int position = 0; position < page.getPositionCount(); position++) {
            ComputedStatistics computed = readComputedStatistics(descriptor, page, position);
            statistics.add(computed);
            statisticsBytes += retainedBytes(computed);
        }
        collected.set(statisticsBytes);
        context.waitForMemory();
        return true;
    }

    private static long retainedBytes(ComputedStatistics computed)
    {
        return Stream.of(computed.getGroupingValues(), computed.getTableStatistics().values(), computed.getColumnStatistics().values())
                .flatMap(Collection::stream)
                .mapToLong(Block::getRetainedSizeInBytes)
                .sum();
    }

    @Override
    public void finish(OperatorOutput output)
    {
        // Only successful end of input reaches here, so the connector receives the statistics at most once
        List<ComputedStatistics> computed = statistics.build();
        statistics = null;
        statisticsWriter.writeStatistics(computed);

        BlockBuilder rows = BIGINT.createBlockBuilder(null, 1);
        if (rowCountEnabled) {
            BIGINT.writeLong(rows, getRowCount(computed));
        }
        else {
            rows.appendNull();
        }
        // The connector consumed the statistics. Do not hold them through the output's waits.
        collected.release();
        context.emitOwned(output, new Page(rows.build()));
    }

    @Override
    public void close()
    {
        memory.close();
    }
}
