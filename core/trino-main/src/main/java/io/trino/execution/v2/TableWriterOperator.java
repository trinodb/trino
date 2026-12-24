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
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.TableWriterOperator.TableWriterInfo;
import io.trino.operator.TaskContext;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.type.Type;
import io.trino.split.PageSinkId;
import io.trino.split.PageSinkManager;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableWriterNode.CreateTarget;
import io.trino.sql.planner.plan.TableWriterNode.InsertTarget;
import io.trino.sql.planner.plan.TableWriterNode.RefreshMaterializedViewTarget;
import io.trino.sql.planner.plan.TableWriterNode.TableExecuteTarget;
import io.trino.sql.planner.plan.TableWriterNode.WriterTarget;
import jakarta.annotation.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.trino.SystemSessionProperties.getCloseIdleWritersTriggerDuration;
import static io.trino.SystemSessionProperties.getIdleWriterMinDataSizeThreshold;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.operator.TableWriterOperator.STATS_START_CHANNEL;
import static io.trino.operator.TableWriterOperator.TableWriterOperatorFactory.createPageSink;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Writes the rows of one driver through its own connector page sink. On success it emits
/// the row count and the sink's fragments for the coordinator to commit; otherwise closing
/// aborts the sink. Any write statistics are partial aggregations of the written columns
/// in stock's layout, with no row count and no fragment: one more row for global ones, or
/// after the fragments, one row for each group, such as a table partition.
public final class TableWriterOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            PageSinkManager pageSinkManager,
            WriterTarget target,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<Integer> columnChannels,
            List<AggregatorFactory> statistics,
            List<Type> statisticGroupingTypes,
            List<Integer> statisticGroupingChannels,
            FlatHashStrategyCompiler hashStrategyCompiler,
            Session session)
    {
        requireNonNull(pageSinkManager, "pageSinkManager is null");
        requireNonNull(tableCredentials, "tableCredentials is null");
        checkArgument(target instanceof CreateTarget || target instanceof InsertTarget || target instanceof RefreshMaterializedViewTarget || target instanceof TableExecuteTarget, "Unsupported writer target: %s", target);
        int[] channels = Ints.toArray(columnChannels);
        List<AggregatorFactory> statisticFactories = ImmutableList.copyOf(statistics);
        List<Type> groupingTypes = ImmutableList.copyOf(statisticGroupingTypes);
        List<Integer> groupingChannels = ImmutableList.copyOf(statisticGroupingChannels);
        requireNonNull(hashStrategyCompiler, "hashStrategyCompiler is null");
        Duration closeIdleWritersTrigger = getCloseIdleWritersTriggerDuration(session);
        DataSize idleWriterMinDataSizeThreshold = getIdleWriterMinDataSizeThreshold(session);
        // Each driver opens its sink through stock's writer
        return new OperatorFactory(operatorId, planNodeId, TableWriterOperator.class.getSimpleName(), context -> new TableWriterOperator(
                context,
                () -> createPageSink(pageSinkManager, session, target, tableCredentials, PageSinkId.fromTaskId(context.taskId())),
                channels,
                statisticFactories,
                groupingTypes,
                groupingChannels,
                hashStrategyCompiler,
                closeIdleWritersTrigger,
                idleWriterMinDataSizeThreshold));
    }

    private final ExecutionContext context;
    private final ConnectorPageSink pageSink;
    private final int[] columnChannels;
    private final DataSize idleWriterMinDataSizeThreshold;
    private final LocalMemoryContext pageSinkMemory;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation inputCopy;
    @Nullable
    private final WriteStatistics statistics;
    private final UncheckedCloseable idleWriterClose;
    private volatile long pageSinkPeakMemory;
    private long rowCount;
    private long writtenBytes;
    private long lastIdleCheckWrittenBytes;
    // Finishing the sink is not a commit. Once finish returns its fragments, the
    // coordinator's commit or rollback owns the written data, so close must not abort.
    private boolean sinkFinished;
    // Set while the sink owns an append or its finish, including the waits after them
    private boolean sinkBusy;
    private boolean closed;

    private TableWriterOperator(
            ExecutionContext context,
            Supplier<ConnectorPageSink> pageSinkFactory,
            int[] columnChannels,
            List<AggregatorFactory> statistics,
            List<Type> statisticGroupingTypes,
            List<Integer> statisticGroupingChannels,
            FlatHashStrategyCompiler hashStrategyCompiler,
            Duration closeIdleWritersTrigger,
            DataSize idleWriterMinDataSizeThreshold)
    {
        this.context = requireNonNull(context, "context is null");
        this.columnChannels = requireNonNull(columnChannels, "columnChannels is null");
        this.idleWriterMinDataSizeThreshold = requireNonNull(idleWriterMinDataSizeThreshold, "idleWriterMinDataSizeThreshold is null");
        this.pageSinkMemory = context.newLocalMemoryContext(TableWriterOperator.class.getSimpleName());
        this.memory = OperatorMemory.create(context);
        this.inputCopy = memory.allocate("TableWriterInput");
        this.statistics = statistics.isEmpty() ? null : new WriteStatistics(context, memory, statistics, Step.PARTIAL, statisticGroupingTypes, statisticGroupingChannels, hashStrategyCompiler);
        // Acquire the sink last, so close owns it as soon as it exists
        this.pageSink = requireNonNull(pageSinkFactory.get(), "pageSink is null");
        // TODO: Time the statistics, without the driver's parked time in the memory waits of WriteStatistics
        context.setInfoSupplier(() -> new TableWriterInfo(
                pageSinkPeakMemory,
                new Duration(0, NANOSECONDS),
                new Duration(0, NANOSECONDS),
                new Duration(pageSink.getValidationCpuNanos(), NANOSECONDS).convertToMostSuccinctTimeUnit()));
        // Like stock's blocked timeout, close idle writers while the driver waits elsewhere
        if (closeIdleWritersTrigger.toMillis() > 0) {
            this.idleWriterClose = context.onIdle(closeIdleWritersTrigger, this::closeIdleWritersWhileWaiting);
        }
        else {
            this.idleWriterClose = () -> {};
        }
    }

    @Override
    public long inputDemand(long downstream)
    {
        // Every input row is written, whatever the consumer of the row count needs
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        // A failed write never clears this, so its sink closes no more idle writers
        sinkBusy = true;
        // A sink may keep the pages it is given until it finishes. The blocks of a
        // stable page are never reused, so the sink can keep them as they are. Any
        // other input may alias reader storage reused once this call returns, so the
        // sink gets a detached copy, charged here until the sink accepts it.
        Page stable = input.stablePage();
        Page columns = stable != null ? stable.getColumns(columnChannels) : input.project(columnChannels).retainFinal(inputCopy, 0);
        if (statistics != null) {
            // The statistics read the same page, so they may keep views of it too
            statistics.add(columns);
        }
        CompletableFuture<?> appended = pageSink.appendPage(columns);
        rowCount += columns.getPositionCount();
        context.recordWriterInputDataSize(columns.getSizeInBytes());
        updateMemory();
        updateWrittenBytes();
        context.await(toListenableFuture(appended), OPERATOR);
        // An accepted page is the sink's to report through its own memory usage
        inputCopy.release();
        context.waitForMemory();
        if (closeIdleWriters()) {
            context.waitForMemory();
        }
        sinkBusy = false;
        return true;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        // A finishing or finished sink closes no more idle writers
        sinkBusy = true;
        CompletableFuture<Collection<Slice>> finished = pageSink.finish();
        context.await(toListenableFuture(finished), OPERATOR);
        Collection<Slice> fragments = getFutureValue(finished);
        sinkFinished = true;
        // A finished sink has released its write buffers. Do not hold their
        // charge while the fragments wait for memory or output credit.
        updateMemory();
        updateWrittenBytes();

        List<Type> types = ImmutableList.<Type>builder()
                .add(BIGINT, VARBINARY)
                .addAll(statistics == null ? List.of() : statistics.types())
                .build();
        PageBuilder builder = new PageBuilder(fragments.size() + 2, types);
        builder.declarePosition();
        BIGINT.writeLong(builder.getBlockBuilder(0), rowCount);
        builder.getBlockBuilder(1).appendNull();
        appendNullStatistics(builder, types.size());
        for (Slice fragment : fragments) {
            builder.declarePosition();
            builder.getBlockBuilder(0).appendNull();
            VARBINARY.writeSlice(builder.getBlockBuilder(1), fragment);
            appendNullStatistics(builder, types.size());
        }
        if (statistics != null && !statistics.grouped()) {
            builder.declarePosition();
            builder.getBlockBuilder(0).appendNull();
            builder.getBlockBuilder(1).appendNull();
            statistics.evaluate(builder, STATS_START_CHANNEL);
        }
        if (context.emitOwned(output, builder.build()) && statistics != null && statistics.grouped()) {
            statistics.evaluateGroups(groups -> {
                int positions = groups.getPositionCount();
                Page page = groups.prependColumn(RunLengthEncodedBlock.create(VARBINARY, null, positions))
                        .prependColumn(RunLengthEncodedBlock.create(BIGINT, null, positions));
                return context.emitOwned(output, page);
            });
        }
    }

    private static void appendNullStatistics(PageBuilder builder, int channelCount)
    {
        for (int channel = STATS_START_CHANNEL; channel < channelCount; channel++) {
            builder.getBlockBuilder(channel).appendNull();
        }
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        idleWriterClose.close();
        try {
            if (!sinkFinished) {
                pageSink.abort();
            }
        }
        finally {
            // The sink may hold memory until its abort completes
            pageSinkMemory.close();
            memory.close();
        }
    }

    private void updateMemory()
    {
        long bytes = pageSink.getMemoryUsage();
        pageSinkMemory.setBytes(bytes);
        pageSinkPeakMemory = Math.max(pageSinkPeakMemory, bytes);
    }

    private void updateWrittenBytes()
    {
        long current = pageSink.getCompletedBytes();
        context.recordPhysicalWrittenData(current - writtenBytes);
        writtenBytes = current;
    }

    // Runs while the driver waits outside this writer. Like stock, never while the sink is busy.
    private void closeIdleWritersWhileWaiting()
    {
        if (!sinkBusy) {
            closeIdleWriters();
        }
    }

    // Lets the sink close writers that stopped receiving rows once the task wrote enough data.
    // The caller waits for any memory the sink now holds.
    private boolean closeIdleWriters()
    {
        TaskContext task = context.taskContext();
        OptionalInt writerCount = task.getMaxWriterCount();
        long written = task.getPhysicalWrittenDataSize();
        if (writerCount.isEmpty() || written - lastIdleCheckWrittenBytes <= idleWriterMinDataSizeThreshold.toBytes() * writerCount.orElseThrow()) {
            return false;
        }
        pageSink.closeIdleWriters();
        updateMemory();
        updateWrittenBytes();
        lastIdleCheckWrittenBytes = written;
        return true;
    }
}
