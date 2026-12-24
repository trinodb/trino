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
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.MergeHandle;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.split.PageSinkId;
import io.trino.split.PageSinkManager;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableWriterNode.MergeTarget;
import jakarta.annotation.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.util.Objects.requireNonNull;

/// Stores the changes of one driver through its own connector merge sink. On success it
/// emits the count of changed rows and the sink's fragments for the coordinator to commit;
/// otherwise closing aborts the sink. As in stock, the last input column marks the insert
/// half of an update split into a delete and an insert, which the sink never sees and the
/// row count skips.
public final class MergeWriterOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            PageSinkManager pageSinkManager,
            MergeTarget target,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<Integer> inputChannels,
            Session session)
    {
        requireNonNull(pageSinkManager, "pageSinkManager is null");
        requireNonNull(tableCredentials, "tableCredentials is null");
        requireNonNull(session, "session is null");
        checkArgument(inputChannels.size() > 1, "Merge writer needs the changed columns and the insert-from-update marker");
        MergeHandle handle = target.getMergeHandle().orElseThrow();
        int[] channels = Ints.toArray(inputChannels);
        return new OperatorFactory(operatorId, planNodeId, MergeWriterOperator.class.getSimpleName(), context -> new MergeWriterOperator(context, memory -> {
            PageSinkId pageSinkId = PageSinkId.fromTaskId(context.taskId());
            return pageSinkManager.createMergeSink(session, handle, tableCredentials, pageSinkId, memory::setBytes);
        }, channels));
    }

    private final ExecutionContext context;
    private final ConnectorMergeSink mergeSink;
    private final int[] inputChannels;
    private final int[] sinkChannels;
    private final LocalMemoryContext mergeSinkMemory;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation inputCopy;
    private long rowCount;
    private long writtenBytes;
    @Nullable
    private CompletableFuture<Collection<Slice>> finishFuture;
    // Finishing the sink is not a commit. Once finish returns its fragments, the
    // coordinator's commit or rollback owns the written data, so close must not abort.
    private boolean sinkFinished;
    private boolean closed;

    private MergeWriterOperator(ExecutionContext context, Function<LocalMemoryContext, ConnectorMergeSink> mergeSinkFactory, int[] inputChannels)
    {
        this.context = requireNonNull(context, "context is null");
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.sinkChannels = IntStream.range(0, inputChannels.length - 1).toArray();
        this.mergeSinkMemory = context.newLocalMemoryContext(MergeWriterOperator.class.getSimpleName());
        this.memory = OperatorMemory.create(context);
        this.inputCopy = memory.allocate("MergeWriterInput");
        // Acquire the sink last, so close owns it as soon as it exists
        this.mergeSink = requireNonNull(mergeSinkFactory.apply(mergeSinkMemory), "mergeSink is null");
    }

    @Override
    public long inputDemand(long downstream)
    {
        // Every change is stored, whatever the consumer of the row count needs
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        // A sink may keep the pages it is given until it finishes, so it gets either
        // blocks that are never reused or a detached copy, charged here until it returns
        Page stable = input.stablePage();
        Page changes = stable != null ? stable.getColumns(inputChannels) : input.project(inputChannels).retainFinal(inputCopy, 0);
        mergeSink.storeMergedRows(changes.getColumns(sinkChannels));
        Block insertsFromUpdates = changes.getBlock(sinkChannels.length);
        int positions = changes.getPositionCount();
        rowCount += positions;
        for (int position = 0; position < positions; position++) {
            rowCount -= TINYINT.getByte(insertsFromUpdates, position);
        }
        updateWrittenBytes();
        // A stored page is the sink's to report through its own memory
        inputCopy.release();
        context.waitForMemory();
        return true;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        finishFuture = mergeSink.finish();
        context.await(toListenableFuture(finishFuture), OPERATOR);
        Collection<Slice> fragments = getFutureValue(finishFuture);
        sinkFinished = true;
        updateWrittenBytes();

        PageBuilder builder = new PageBuilder(fragments.size() + 1, List.of(BIGINT, VARBINARY));
        builder.declarePosition();
        BIGINT.writeLong(builder.getBlockBuilder(0), rowCount);
        builder.getBlockBuilder(1).appendNull();
        for (Slice fragment : fragments) {
            builder.declarePosition();
            builder.getBlockBuilder(0).appendNull();
            VARBINARY.writeSlice(builder.getBlockBuilder(1), fragment);
        }
        context.emitOwned(output, builder.build());
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(memory);
            // The sink may hold memory until its abort completes
            closer.register(mergeSinkMemory::close);
            if (!sinkFinished) {
                closer.register(mergeSink::abort);
                if (finishFuture != null) {
                    // Runs before the abort, as in stock
                    closer.register(() -> finishFuture.cancel(true));
                }
            }
        }
    }

    private void updateWrittenBytes()
    {
        long current = mergeSink.getCompletedBytes();
        context.recordPhysicalWrittenData(current - writtenBytes);
        writtenBytes = current;
    }
}
