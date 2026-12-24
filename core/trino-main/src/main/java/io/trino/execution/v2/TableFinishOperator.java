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
import io.airlift.slice.Slice;
import io.airlift.units.Duration;
import io.trino.execution.TableExecuteContext;
import io.trino.execution.TableExecuteContextManager;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.TableFinishInfo;
import io.trino.operator.TableFinishOperator.TableFinisher;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorOutputMetadata;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.StatisticAggregationsDescriptor;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.ComputedStatisticsPages.readComputedStatistics;
import static io.trino.operator.TableWriterOperator.FRAGMENT_CHANNEL;
import static io.trino.operator.TableWriterOperator.ROW_COUNT_CHANNEL;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Collects the row counts and fragments of every writer, then passes the fragments
/// to the connector's finish once input completes and emits the total row count.
/// A table procedure that rewrites the table's data emits no row count, but one row
/// for each metric its finish reports. The coordinator still commits or rolls back
/// the transaction afterward. Writers that collect statistics send partial aggregations
/// in rows with no row count and no fragment, which a final aggregation combines for the
/// connector's finish, into one result for global statistics, or one for each group.
public final class TableFinishOperator
        implements Operator
{
    private static final int SLICE_INSTANCE_SIZE = instanceSize(Slice.class);

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            TableFinisher tableFinisher,
            List<AggregatorFactory> statistics,
            List<Type> statisticGroupingTypes,
            List<Integer> statisticGroupingChannels,
            FlatHashStrategyCompiler hashStrategyCompiler,
            StatisticAggregationsDescriptor<Integer> descriptor,
            TableExecuteContextManager tableExecuteContextManager,
            boolean outputRowCount)
    {
        requireNonNull(tableFinisher, "tableFinisher is null");
        List<AggregatorFactory> statisticFactories = ImmutableList.copyOf(statistics);
        List<Type> groupingTypes = ImmutableList.copyOf(statisticGroupingTypes);
        List<Integer> groupingChannels = ImmutableList.copyOf(statisticGroupingChannels);
        requireNonNull(hashStrategyCompiler, "hashStrategyCompiler is null");
        requireNonNull(descriptor, "descriptor is null");
        requireNonNull(tableExecuteContextManager, "tableExecuteContextManager is null");
        return new OperatorFactory(operatorId, planNodeId, TableFinishOperator.class.getSimpleName(), context -> {
            QueryId queryId = context.queryId();
            return new TableFinishOperator(context, tableFinisher, statisticFactories, groupingTypes, groupingChannels, hashStrategyCompiler, descriptor, tableExecuteContextManager.getTableExecuteContextForQuery(queryId), outputRowCount);
        });
    }

    private final ExecutionContext context;
    private final TableFinisher tableFinisher;
    private final TableExecuteContext tableExecuteContext;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation fragmentsMemory;
    private final OperatorMemory.Allocation statisticsCopy;
    @Nullable
    private final WriteStatistics statistics;
    private final StatisticAggregationsDescriptor<Integer> descriptor;
    private final boolean outputRowCount;
    @Nullable
    private ImmutableList.Builder<Slice> fragments = ImmutableList.builder();
    private long fragmentsBytes;
    private volatile Optional<ConnectorOutputMetadata> outputMetadata = Optional.empty();
    private long rowCount;

    private TableFinishOperator(
            ExecutionContext context,
            TableFinisher tableFinisher,
            List<AggregatorFactory> statistics,
            List<Type> statisticGroupingTypes,
            List<Integer> statisticGroupingChannels,
            FlatHashStrategyCompiler hashStrategyCompiler,
            StatisticAggregationsDescriptor<Integer> descriptor,
            TableExecuteContext tableExecuteContext,
            boolean outputRowCount)
    {
        this.context = requireNonNull(context, "context is null");
        this.tableFinisher = requireNonNull(tableFinisher, "tableFinisher is null");
        this.tableExecuteContext = requireNonNull(tableExecuteContext, "tableExecuteContext is null");
        this.memory = OperatorMemory.create(context);
        this.fragmentsMemory = memory.allocate("TableFinishFragments");
        this.statisticsCopy = memory.allocate("TableFinishStatisticsInput");
        this.statistics = statistics.isEmpty() ? null : new WriteStatistics(context, memory, statistics, Step.FINAL, statisticGroupingTypes, statisticGroupingChannels, hashStrategyCompiler);
        this.descriptor = requireNonNull(descriptor, "descriptor is null");
        this.outputRowCount = outputRowCount;
        // TODO: Time the statistics, without the driver's parked time in the memory waits of WriteStatistics
        context.setInfoSupplier(() -> new TableFinishInfo(outputMetadata, new Duration(0, NANOSECONDS), new Duration(0, NANOSECONDS)));
    }

    @Override
    public long inputDemand(long downstream)
    {
        // The write finishes only with the fragments of every writer
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        Block rowCounts = input.block(ROW_COUNT_CHANNEL);
        Block fragmentBlock = input.block(FRAGMENT_CHANNEL);
        // The fragments of a stable page share its block, which its producer
        // never reuses. Any other input may alias reader storage, so its
        // fragments are copied, and the copies are reserved before they exist.
        boolean stable = input.stablePage() != null;
        if (!stable) {
            long copiedBytes = 0;
            for (int position = 0; position < input.positionCount(); position++) {
                if (!fragmentBlock.isNull(position)) {
                    copiedBytes += copiedSize(VARBINARY.getSlice(fragmentBlock, position).length());
                }
            }
            if (copiedBytes > 0) {
                chargeFragments(copiedBytes);
            }
        }
        boolean hasFragments = false;
        for (int position = 0; position < input.positionCount(); position++) {
            if (!rowCounts.isNull(position)) {
                rowCount += BIGINT.getLong(rowCounts, position);
            }
            if (!fragmentBlock.isNull(position)) {
                Slice fragment = VARBINARY.getSlice(fragmentBlock, position);
                fragments.add(stable ? fragment : fragment.copy());
                hasFragments = true;
            }
        }
        if (stable && hasFragments) {
            chargeFragments(fragmentBlock.getRetainedSizeInBytes());
        }
        if (statistics != null) {
            addStatistics(input, rowCounts, fragmentBlock);
        }
        return true;
    }

    private void chargeFragments(long bytes)
    {
        fragmentsBytes += bytes;
        fragmentsMemory.set(fragmentsBytes);
        context.waitForMemory();
    }

    // Statistics rows have neither a row count nor a fragment. A final state may keep a
    // view of its input, so it reads a stable page, or else a copy of the rows.
    private void addStatistics(Batch input, Block rowCounts, Block fragmentBlock)
    {
        int[] positions = new int[input.positionCount()];
        int count = 0;
        for (int position = 0; position < input.positionCount(); position++) {
            if (rowCounts.isNull(position) && fragmentBlock.isNull(position)) {
                positions[count++] = position;
            }
        }
        if (count == 0) {
            return;
        }
        Page stable = input.stablePage();
        statistics.add(stable != null ? stable.getPositions(positions, 0, count) : input.select(positionsList(positions, 0, count)).retainFinal(statisticsCopy, 0));
        statisticsCopy.release();
    }

    // The retained size of the compact copy that Slice.copy() makes
    private static long copiedSize(int length)
    {
        return length == 0 ? EMPTY_SLICE.getRetainedSize() : SLICE_INSTANCE_SIZE + sizeOfByteArray(length);
    }

    @Override
    public void finish(OperatorOutput output)
    {
        // Only successful end of input reaches here, so the connector finishes the write at most once
        List<Slice> written = fragments.build();
        fragments = null;
        List<ComputedStatistics> computed = ImmutableList.of();
        if (statistics != null && statistics.grouped()) {
            // No statistics row means no group, as when no writer wrote a row
            // TODO: Charge the computed statistics until the finish completes, as StatisticsWriterOperator does
            ImmutableList.Builder<ComputedStatistics> groups = ImmutableList.builder();
            statistics.evaluateGroups(page -> {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    groups.add(readComputedStatistics(descriptor, page, position));
                }
                return true;
            });
            computed = groups.build();
        }
        else if (statistics != null) {
            PageBuilder builder = new PageBuilder(1, statistics.types());
            builder.declarePosition();
            statistics.evaluate(builder, 0);
            computed = ImmutableList.of(readComputedStatistics(descriptor, builder.build(), 0));
        }
        outputMetadata = tableFinisher.finishTable(written, computed, tableExecuteContext);
        // The connector consumed the fragments. Do not hold them through the output's waits.
        fragmentsMemory.release();

        // As in stock, the metrics a table procedure's finish reports replace the row count
        Optional<Map<String, Long>> metrics = tableExecuteContext.getMetrics();
        if (metrics.isPresent()) {
            emitMetrics(output, metrics.orElseThrow());
        }
        else if (outputRowCount) {
            PageBuilder builder = new PageBuilder(1, List.of(BIGINT));
            builder.declarePosition();
            BIGINT.writeLong(builder.getBlockBuilder(0), rowCount);
            context.emitOwned(output, builder.build());
        }
    }

    private void emitMetrics(OperatorOutput output, Map<String, Long> metrics)
    {
        if (metrics.isEmpty()) {
            return;
        }
        PageBuilder builder = new PageBuilder(metrics.size(), List.of(VARCHAR, BIGINT));
        metrics.forEach((name, value) -> {
            VARCHAR.writeSlice(builder.getBlockBuilder(0), utf8Slice(name));
            BIGINT.writeLong(builder.getBlockBuilder(1), value);
            builder.declarePosition();
        });
        context.emitOwned(output, builder.build());
    }

    @Override
    public void close()
    {
        memory.close();
    }
}
