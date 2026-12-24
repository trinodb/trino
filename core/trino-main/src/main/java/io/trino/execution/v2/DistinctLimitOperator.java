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
import io.trino.operator.GroupByHash;
import io.trino.operator.UpdateMemory;
import io.trino.operator.Work;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.math.LongMath.saturatedAdd;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * Emits at most {@code limit} distinct key tuples projected onto the distinct
 * channels and stops early once the limit is reached, reusing stock's
 * {@link GroupByHash} over borrowed batches.
 */
public final class DistinctLimitOperator
        implements Operator, UpdateMemory
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> distinctTypes,
            List<Integer> distinctChannels,
            long limit,
            FlatHashStrategyCompiler hashStrategyCompiler)
    {
        requireNonNull(planNodeId, "planNodeId is null");
        List<Type> types = ImmutableList.copyOf(requireNonNull(distinctTypes, "distinctTypes is null"));
        int[] channels = Ints.toArray(requireNonNull(distinctChannels, "distinctChannels is null"));
        checkArgument(!types.isEmpty(), "distinctTypes is empty");
        checkArgument(types.size() == channels.length, "distinctTypes and distinctChannels sizes don't match");
        checkArgument(limit >= 0, "limit must be at least zero");
        requireNonNull(hashStrategyCompiler, "hashStrategyCompiler is null");
        return new OperatorFactory(
                operatorId,
                planNodeId,
                DistinctLimitOperator.class.getSimpleName(),
                context -> new DistinctLimitOperator(context, types, channels, limit, hashStrategyCompiler));
    }

    private final ExecutionContext context;
    private final List<Type> distinctTypes;
    private final int[] distinctChannels;
    private final FlatHashStrategyCompiler hashStrategyCompiler;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation state;

    private long remainingLimit;
    private long nextDistinctId;
    @Nullable
    private GroupByHash groupByHash;

    private DistinctLimitOperator(
            ExecutionContext context,
            List<Type> distinctTypes,
            int[] distinctChannels,
            long limit,
            FlatHashStrategyCompiler hashStrategyCompiler)
    {
        this.context = requireNonNull(context, "context is null");
        this.distinctTypes = distinctTypes;
        this.distinctChannels = distinctChannels;
        this.hashStrategyCompiler = hashStrategyCompiler;
        remainingLimit = limit;
        memory = OperatorMemory.create(context);
        state = memory.allocate("DistinctLimit");
    }

    @Override
    public boolean isInitiallyFinished()
    {
        return remainingLimit == 0;
    }

    @Override
    public long inputDemand(long downstream)
    {
        return remainingLimit == 0 ? 0 : Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (remainingLimit == 0) {
            return false;
        }
        int positions = input.positionCount();
        if (positions == 0) {
            return true;
        }

        // A batch over a stable page, or a region of one, hashes its columns without a copy
        Page stable = input.stablePage();
        Page distinctPage = stable != null
                ? stable.getColumns(distinctChannels)
                : new Page(positions, input.blocks(distinctChannels));

        // TODO: Work, UpdateMemory and isInputBorrowed() are temporary glue for the V1 GroupByHash.
        //  Drop them once a V2-native hash charges OperatorMemory itself.
        if (groupByHash == null) {
            groupByHash = createGroupByHash(
                    context.session(),
                    distinctTypes,
                    false,
                    toIntExact(min(remainingLimit, 10_000)),
                    hashStrategyCompiler,
                    this);
            state.reserve(groupByHash.getEstimatedSize());
        }

        long groupIdsBytes = sizeOfIntArray(positions);
        state.reserve(saturatedAdd(groupByHash.getEstimatedSize(), groupIdsBytes));
        Work<int[]> work = groupByHash.getGroupIds(distinctPage);
        // For borrowed input the hash's estimate includes the group ids its work owns, so this
        // keeps them charged while the work runs. After getResult() hands them over, the charge
        // keeps them until groupIds is cleared, and the reserve for distinct positions adds them.
        state.set(groupByHash.getEstimatedSize());
        context.waitForMemory();
        while (!work.process()) {
            context.waitForMemory();
        }
        int[] groupIds = work.getResult();
        verify(groupIds.length == positions, "Expected one groupId for each input position");

        long resultingPositions = min(groupByHash.getGroupCount() - nextDistinctId, remainingLimit);
        if (resultingPositions == 0) {
            groupIds = null;
            state.set(groupByHash.getEstimatedSize());
            context.waitForMemory();
            return true;
        }

        int count = toIntExact(resultingPositions);
        int[] distinctPositions = null;
        if (count < positions) {
            long positionsBytes = sizeOfIntArray(count);
            state.reserve(saturatedAdd(saturatedAdd(groupByHash.getEstimatedSize(), groupIdsBytes), positionsBytes));
            distinctPositions = new int[count];
            int distinctCount = 0;
            for (int position = 0; position < positions && distinctCount < count; position++) {
                if (groupIds[position] == nextDistinctId) {
                    distinctPositions[distinctCount++] = position;
                    nextDistinctId++;
                }
            }
            verify(distinctCount == count);
        }
        else {
            nextDistinctId += count;
            verify(nextDistinctId == groupByHash.getGroupCount());
        }
        groupIds = null;
        remainingLimit -= count;

        // Release hash state before emitting the final batch so downstream backpressure does not hold it.
        if (remainingLimit == 0) {
            releaseHash();
        }
        else {
            state.set(groupByHash.getEstimatedSize());
            context.waitForMemory();
        }

        boolean more;
        Batch projected = input.project(distinctChannels);
        if (distinctPositions == null) {
            more = output.emitFinal(projected);
        }
        else {
            SelectedPositions selected = positionsList(distinctPositions, 0, count);
            try (var _ = memory.charge(selected.getRetainedSizeInBytes())) {
                more = output.emitFinal(projected.select(selected));
            }
        }
        if (!more) {
            releaseHash();
        }
        return more && remainingLimit > 0;
    }

    @Override
    public boolean isInputBorrowed()
    {
        return true;
    }

    @Override
    public boolean update()
    {
        if (groupByHash == null) {
            return true;
        }
        state.set(groupByHash.getEstimatedSize());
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
        groupByHash = null;
        memory.close();
    }

    private void releaseHash()
    {
        groupByHash = null;
        state.release();
    }
}
