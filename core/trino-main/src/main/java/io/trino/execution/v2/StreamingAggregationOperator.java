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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.aggregation.Aggregator;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.type.BlockTypeOperators;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import jakarta.annotation.Nullable;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.math.LongMath.saturatedAdd;
import static io.trino.util.MoreLists.mappedCopy;
import static java.util.Objects.requireNonNull;

/**
 * Truly streaming grouped aggregation over pre-grouped contiguous input runs.
 * Retains at most one open group (copied as a single-row key page without aliasing
 * input page storage) plus one output {@link PageBuilder}.
 */
public final class StreamingAggregationOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            List<AggregatorFactory> aggregatorFactories,
            BlockTypeOperators blockTypeOperators,
            boolean detachBorrowedInput)
    {
        requireNonNull(groupByTypes, "groupByTypes is null");
        requireNonNull(groupByChannels, "groupByChannels is null");
        requireNonNull(aggregatorFactories, "aggregatorFactories is null");
        requireNonNull(blockTypeOperators, "blockTypeOperators is null");
        checkArgument(!groupByChannels.isEmpty(), "groupByChannels is empty");
        checkArgument(groupByTypes.size() == groupByChannels.size(), "groupByTypes and groupByChannels sizes differ");

        List<Type> keyTypes = ImmutableList.copyOf(groupByTypes);
        AggregationInputs denseInputs = AggregationInputs.create(groupByChannels, aggregatorFactories);
        int[] keyChannels = Ints.toArray(denseInputs.keyChannels());
        List<AggregatorFactory> factories = denseInputs.aggregatorFactories();
        int[] inputs = denseInputs.channels();
        boolean detach = detachBorrowedInput && !factories.isEmpty();
        BlockPositionIsIdentical[] identicalOperators = keyTypes.stream()
                .map(blockTypeOperators::getIdenticalOperator)
                .toArray(BlockPositionIsIdentical[]::new);
        List<Type> outputTypes = ImmutableList.<Type>builder()
                .addAll(keyTypes)
                .addAll(factories.stream().map(AggregatorFactory::getOutputType).toList())
                .build();
        return new OperatorFactory(
                operatorId,
                planNodeId,
                StreamingAggregationOperator.class.getSimpleName(),
                context -> new StreamingAggregationOperator(context, inputs, keyTypes, keyChannels, identicalOperators, factories, outputTypes, detach));
    }

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation state;
    private final int[] inputs;
    private final List<Type> groupByTypes;
    private final int[] groupByChannels;
    private final BlockPositionIsIdentical[] identicalOperators;
    private final List<AggregatorFactory> aggregatorFactories;
    private final boolean detachBorrowedInput;
    private final AggregationMetrics metrics = new AggregationMetrics();
    private final PageBuilder pageBuilder;

    @Nullable
    private List<Aggregator> aggregators;
    @Nullable
    private Page currentGroupKeys;
    @Nullable
    private Block[] currentGroupBlocks;
    private long activeInputBytes;

    private StreamingAggregationOperator(
            ExecutionContext context,
            int[] inputs,
            List<Type> groupByTypes,
            int[] groupByChannels,
            BlockPositionIsIdentical[] identicalOperators,
            List<AggregatorFactory> aggregatorFactories,
            List<Type> outputTypes,
            boolean detachBorrowedInput)
    {
        this.context = requireNonNull(context, "context is null");
        this.memory = OperatorMemory.create(context);
        this.state = memory.allocate("StreamingAggregation");
        this.inputs = inputs;
        this.groupByTypes = groupByTypes;
        this.groupByChannels = groupByChannels;
        this.identicalOperators = identicalOperators;
        this.aggregatorFactories = mappedCopy(aggregatorFactories, AggregatorFactory::duplicate);
        this.detachBorrowedInput = detachBorrowedInput;
        this.pageBuilder = new PageBuilder(outputTypes);
    }

    @Override
    public long inputDemand(long downstream)
    {
        // A group closes only where the next one starts, so no output limit bounds the input
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int positions = input.positionCount();
        if (positions == 0) {
            return true;
        }
        if (!detachBorrowedInput) {
            return aggregate(new Page(positions, input.blocks(inputs)), output);
        }
        Page stable = input.stablePage();
        if (stable != null) {
            return aggregate(stable.getColumns(inputs), output);
        }
        long live = retainedBytes();
        Batch.CopiedPage copied = input.project(inputs).retainFinal(bytes -> state.reserve(saturatedAdd(live, bytes)));
        activeInputBytes = copied.retainedBytes();
        try {
            boolean more = aggregate(copied.page(), output);
            activeInputBytes = 0;
            if (more) {
                reserveMemory();
            }
            return more;
        }
        finally {
            activeInputBytes = 0;
        }
    }

    private boolean aggregate(Page page, OperatorOutput output)
    {
        int positions = page.getPositionCount();
        Block[] groupByBlocks = loadGroupByBlocks(page);
        int groupStart = 0;

        if (currentGroupKeys != null) {
            if (!sameGroup(currentGroupBlocks, 0, groupByBlocks, 0)) {
                if (!finishCurrentGroup(output)) {
                    return false;
                }
            }
            else {
                int nextGroupStart = findNextGroupStart(0, positions, groupByBlocks);
                addRowsToAggregates(page, 0, nextGroupStart);
                if (nextGroupStart < positions) {
                    if (!finishCurrentGroup(output)) {
                        return false;
                    }
                    groupStart = nextGroupStart;
                }
                else {
                    reserveMemory();
                    return true;
                }
            }
        }

        while (groupStart < positions) {
            context.checkpoint();
            int nextGroupStart = findNextGroupStart(groupStart, positions, groupByBlocks);
            addRowsToAggregates(page, groupStart, nextGroupStart);
            if (nextGroupStart < positions) {
                if (!evaluateAndAppendGroup(groupByBlocks, groupStart, output)) {
                    return false;
                }
                groupStart = nextGroupStart;
            }
            else {
                captureCurrentGroup(groupByBlocks, groupStart);
                reserveMemory();
                return true;
            }
        }
        return true;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        if (currentGroupKeys != null && !finishCurrentGroup(output)) {
            release();
            return;
        }
        if (!pageBuilder.isEmpty()) {
            Page result = pageBuilder.build();
            release();
            context.emitOwned(output, result);
            return;
        }
        release();
    }

    @VisibleForTesting
    void verifyReleased()
    {
        memory.verifyReleased();
    }

    @Override
    public void close()
    {
        reset();
        memory.close();
        context.setLatestMetrics(metrics.getMetrics());
    }

    private Block[] loadGroupByBlocks(Page page)
    {
        Block[] blocks = new Block[groupByChannels.length];
        for (int i = 0; i < groupByChannels.length; i++) {
            blocks[i] = page.getBlock(groupByChannels[i]);
        }
        return blocks;
    }

    private int findNextGroupStart(int startPosition, int positions, Block[] groupByBlocks)
    {
        for (int position = startPosition + 1; position < positions; position++) {
            if (!sameGroup(groupByBlocks, startPosition, groupByBlocks, position)) {
                return position;
            }
        }
        return positions;
    }

    private boolean sameGroup(Block[] leftBlocks, int leftPosition, Block[] rightBlocks, int rightPosition)
    {
        // Check from the last key channel first so a trailing AssignUniqueId column short-circuits immediately.
        for (int channel = identicalOperators.length - 1; channel >= 0; channel--) {
            if (!identicalOperators[channel].isIdentical(leftBlocks[channel], leftPosition, rightBlocks[channel], rightPosition)) {
                return false;
            }
        }
        return true;
    }

    private void addRowsToAggregates(Page page, int startPosition, int endPosition)
    {
        if (aggregatorFactories.isEmpty()) {
            return;
        }
        if (aggregators == null) {
            aggregators = aggregatorFactories.stream()
                    .map(AggregatorFactory::createAggregator)
                    .collect(toImmutableList());
        }
        Page region = (startPosition == 0 && endPosition == page.getPositionCount())
                ? page
                : page.getRegion(startPosition, endPosition - startPosition);
        // TODO: read the clock once per page, without counting the time in downstream operators and memory waits
        long start = System.nanoTime();
        for (Aggregator aggregator : aggregators) {
            aggregator.processPage(region);
        }
        metrics.recordAccumulatorUpdateTimeSince(start);
    }

    private boolean finishCurrentGroup(OperatorOutput output)
    {
        return evaluateAndAppendGroup(currentGroupBlocks, 0, output);
    }

    private boolean evaluateAndAppendGroup(Block[] groupByBlocks, int position, OperatorOutput output)
    {
        if (aggregators != null) {
            for (Aggregator aggregator : aggregators) {
                while (!aggregator.prepareFinal(this::updateMemory)) {
                    context.waitForMemory();
                }
            }
        }

        pageBuilder.declarePosition();
        for (int channel = 0; channel < groupByTypes.size(); channel++) {
            Block block = groupByBlocks[channel];
            pageBuilder.getBlockBuilder(channel).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
        }
        // Drop a captured key only here, so the memory updates in prepareFinal still count it
        currentGroupKeys = null;
        currentGroupBlocks = null;
        if (aggregators != null) {
            int offset = groupByTypes.size();
            for (int i = 0; i < aggregators.size(); i++) {
                aggregators.get(i).evaluate(pageBuilder.getBlockBuilder(offset + i));
            }
            aggregators = null;
        }

        if (pageBuilder.isFull()) {
            Page result = pageBuilder.build();
            pageBuilder.reset();
            // Update operator memory before emitting so output bytes are never double-charged across downstream waits.
            updateMemory();
            return context.emitOwned(output, result);
        }
        return true;
    }

    private void captureCurrentGroup(Block[] groupByBlocks, int position)
    {
        PageBuilder singleRow = new PageBuilder(1, groupByTypes);
        singleRow.declarePosition();
        for (int channel = 0; channel < groupByTypes.size(); channel++) {
            Block block = groupByBlocks[channel];
            singleRow.getBlockBuilder(channel).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
        }
        Page copy = singleRow.build();
        Block[] blocks = new Block[groupByTypes.size()];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = copy.getBlock(channel);
        }
        currentGroupKeys = copy;
        currentGroupBlocks = blocks;
    }

    private void reserveMemory()
    {
        if (!updateMemory()) {
            context.waitForMemory();
        }
    }

    private boolean updateMemory()
    {
        state.set(retainedBytes());
        return !context.isWaitingForMemory();
    }

    private long retainedBytes()
    {
        long bytes = saturatedAdd(pageBuilder.getRetainedSizeInBytes(), activeInputBytes);
        if (currentGroupKeys != null) {
            bytes = saturatedAdd(bytes, currentGroupKeys.getRetainedSizeInBytes());
        }
        if (aggregators != null) {
            for (Aggregator aggregator : aggregators) {
                bytes = saturatedAdd(bytes, aggregator.getEstimatedSize());
            }
        }
        return bytes;
    }

    private void release()
    {
        reset();
        state.release();
    }

    private void reset()
    {
        activeInputBytes = 0;
        currentGroupKeys = null;
        currentGroupBlocks = null;
        aggregators = null;
        pageBuilder.reset();
    }
}
