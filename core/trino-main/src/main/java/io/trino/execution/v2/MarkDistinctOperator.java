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
import io.trino.operator.MarkDistinctHash;
import io.trino.operator.UpdateMemory;
import io.trino.operator.Work;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.math.LongMath.saturatedAdd;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static java.util.Objects.requireNonNull;

/**
 * Marks the first occurrence of each distinct key tuple with a trailing BOOLEAN
 * column, reusing stock's {@link MarkDistinctHash} over borrowed batches while
 * keeping non-distinct columns unloaded.
 */
public final class MarkDistinctOperator
        implements Operator, UpdateMemory
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> distinctTypes,
            List<Integer> markDistinctChannels,
            FlatHashStrategyCompiler hashStrategyCompiler)
    {
        requireNonNull(planNodeId, "planNodeId is null");
        List<Type> types = ImmutableList.copyOf(requireNonNull(distinctTypes, "distinctTypes is null"));
        int[] channels = Ints.toArray(requireNonNull(markDistinctChannels, "markDistinctChannels is null"));
        checkArgument(!types.isEmpty(), "distinctTypes is empty");
        checkArgument(types.size() == channels.length, "distinctTypes and markDistinctChannels sizes don't match");
        requireNonNull(hashStrategyCompiler, "hashStrategyCompiler is null");
        return new OperatorFactory(
                operatorId,
                planNodeId,
                MarkDistinctOperator.class.getSimpleName(),
                context -> new MarkDistinctOperator(context, types, channels, hashStrategyCompiler));
    }

    private final ExecutionContext context;
    private final List<Type> distinctTypes;
    private final int[] markDistinctChannels;
    private final FlatHashStrategyCompiler hashStrategyCompiler;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation state;

    @Nullable
    private MarkDistinctHash markDistinctHash;

    private MarkDistinctOperator(
            ExecutionContext context,
            List<Type> distinctTypes,
            int[] markDistinctChannels,
            FlatHashStrategyCompiler hashStrategyCompiler)
    {
        this.context = requireNonNull(context, "context is null");
        this.distinctTypes = distinctTypes;
        this.markDistinctChannels = markDistinctChannels;
        this.hashStrategyCompiler = hashStrategyCompiler;
        memory = OperatorMemory.create(context);
        state = memory.allocate("MarkDistinct");
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int positions = input.positionCount();
        if (positions == 0) {
            return true;
        }

        Page stable = input.stablePage();
        Page distinctPage = stable != null
                ? stable.getColumns(markDistinctChannels)
                : new Page(positions, input.blocks(markDistinctChannels));

        if (markDistinctHash == null) {
            markDistinctHash = new MarkDistinctHash(context.session(), distinctTypes, hashStrategyCompiler, this);
            state.reserve(markDistinctHash.getEstimatedSize());
        }

        state.reserve(saturatedAdd(markDistinctHash.getEstimatedSize(), sizeOfIntArray(positions)));
        Work<Block> work = markDistinctHash.markDistinctRows(distinctPage);
        state.set(markDistinctHash.getEstimatedSize());
        context.waitForMemory();
        while (!work.process()) {
            context.waitForMemory();
        }
        Block mask = work.getResult();
        state.set(markDistinctHash.getEstimatedSize());
        context.waitForMemory();

        boolean more;
        if (stable != null) {
            Page outputPage = stable.appendColumn(mask);
            long ownedBytes = saturatedAdd(Page.getInstanceSizeInBytes(outputPage.getChannelCount()), mask.getRetainedSizeInBytes());
            more = context.emitOwned(output, outputPage, ownedBytes);
        }
        else {
            try (var _ = memory.charge(mask.getRetainedSizeInBytes())) {
                more = output.emitFinal(input.append(Batch.Column.fixed(mask)));
            }
        }
        if (!more) {
            releaseHash();
        }
        return more;
    }

    @Override
    public boolean isInputBorrowed()
    {
        return true;
    }

    @Override
    public boolean update()
    {
        if (markDistinctHash == null) {
            return true;
        }
        state.set(markDistinctHash.getEstimatedSize());
        return !context.isWaitingForMemory();
    }

    @Override
    public void finish(OperatorOutput output)
    {
        releaseHash();
    }

    @Override
    public void close()
    {
        markDistinctHash = null;
        memory.close();
    }

    private void releaseHash()
    {
        markDistinctHash = null;
        state.release();
    }
}
