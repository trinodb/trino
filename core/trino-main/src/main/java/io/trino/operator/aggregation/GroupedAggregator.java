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
package io.trino.operator.aggregation;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.primitives.Ints;
import io.airlift.units.DataSize;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.UpdateMemory;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Step;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

public class GroupedAggregator
{
    private static final long PREFETCH_MIN_STATE_SIZE_IN_BYTES = DataSize.of(8, MEGABYTE).toBytes();
    private static final int PREFETCH_BATCH_SIZE = 128;

    private final GroupedAccumulator accumulator;
    private AggregationNode.Step step;
    private final Type intermediateType;
    private final Type finalType;
    private final int[] inputChannels;
    private final OptionalInt maskChannel;
    private final AggregationMaskBuilder maskBuilder;
    private final AggregationMetrics metrics;
    private final boolean prefetchSupported;
    private int[] prefetchGroupIds;

    public GroupedAggregator(
            GroupedAccumulator accumulator,
            Step step,
            Type intermediateType,
            Type finalType,
            List<Integer> inputChannels,
            OptionalInt maskChannel,
            AggregationMaskBuilder maskBuilder,
            AggregationMetrics metrics)
    {
        this.accumulator = requireNonNull(accumulator, "accumulator is null");
        this.prefetchSupported = accumulator.isPrefetchSupported();
        this.step = requireNonNull(step, "step is null");
        this.intermediateType = requireNonNull(intermediateType, "intermediateType is null");
        this.finalType = requireNonNull(finalType, "finalType is null");
        this.inputChannels = Ints.toArray(requireNonNull(inputChannels, "inputChannels is null"));
        this.maskChannel = requireNonNull(maskChannel, "maskChannel is null");
        this.maskBuilder = requireNonNull(maskBuilder, "maskBuilder is null");
        this.metrics = requireNonNull(metrics, "metrics is null");
        checkArgument(step.isInputRaw() || inputChannels.size() == 1, "expected 1 input channel for intermediate aggregation");
    }

    public long getEstimatedSize()
    {
        return accumulator.getEstimatedSize();
    }

    public Type getType()
    {
        if (step.isOutputPartial()) {
            return intermediateType;
        }
        return finalType;
    }

    public void processPage(int groupCount, int[] groupIds, Page page)
    {
        accumulator.setGroupCount(groupCount);

        if (step.isInputRaw()) {
            Page arguments = page.getColumns(inputChannels);
            Optional<Block> maskBlock = Optional.empty();
            if (maskChannel.isPresent()) {
                maskBlock = Optional.of(page.getBlock(maskChannel.orElseThrow()));
            }
            AggregationMask mask = maskBuilder.buildAggregationMask(arguments, maskBlock);

            if (mask.isSelectNone()) {
                return;
            }
            long start = System.nanoTime();
            if (mask.isSelectAll() && shouldPrefetch()) {
                int positionCount = arguments.getPositionCount();
                for (int offset = 0; offset < positionCount; offset += PREFETCH_BATCH_SIZE) {
                    int length = min(PREFETCH_BATCH_SIZE, positionCount - offset);
                    int[] batchGroupIds = prefetchBatch(groupIds, offset, length);
                    accumulator.addInput(batchGroupIds, arguments.getRegion(offset, length), AggregationMask.createSelectAll(length));
                }
            }
            else {
                accumulator.addInput(groupIds, arguments, mask);
            }
            metrics.recordAccumulatorUpdateTimeSince(start);
        }
        else {
            long start = System.nanoTime();
            Block block = page.getBlock(inputChannels[0]);
            if (shouldPrefetch()) {
                int positionCount = block.getPositionCount();
                for (int offset = 0; offset < positionCount; offset += PREFETCH_BATCH_SIZE) {
                    int length = min(PREFETCH_BATCH_SIZE, positionCount - offset);
                    int[] batchGroupIds = prefetchBatch(groupIds, offset, length);
                    accumulator.addIntermediate(batchGroupIds, block.getRegion(offset, length));
                }
            }
            else {
                accumulator.addIntermediate(groupIds, block);
            }
            metrics.recordAccumulatorUpdateTimeSince(start);
        }
    }

    @VisibleForTesting
    boolean isPrefetchSupported()
    {
        return prefetchSupported;
    }

    private boolean shouldPrefetch()
    {
        return prefetchSupported && accumulator.getEstimatedSize() >= PREFETCH_MIN_STATE_SIZE_IN_BYTES;
    }

    /**
     * The update loops of the accumulators are too long for the CPU to overlap the cache misses of
     * many rows. When the states are larger than the CPU caches, the rows are therefore processed in
     * small batches, and the states of a batch are first loaded in a tight loop, which overlaps
     * the misses, so that the update loop finds them in the cache.
     */
    private int[] prefetchBatch(int[] groupIds, int offset, int length)
    {
        if (prefetchGroupIds == null) {
            prefetchGroupIds = new int[PREFETCH_BATCH_SIZE];
        }
        System.arraycopy(groupIds, offset, prefetchGroupIds, 0, length);
        accumulator.prefetch(prefetchGroupIds, length);
        return prefetchGroupIds;
    }

    public void prepareFinal(UpdateMemory updateMemory)
    {
        accumulator.prepareFinal(updateMemory);
    }

    public void evaluate(int groupId, BlockBuilder output)
    {
        if (step.isOutputPartial()) {
            accumulator.evaluateIntermediate(groupId, output);
        }
        else {
            accumulator.evaluateFinal(groupId, output);
        }
    }

    // todo this should return a new GroupedAggregator instead of modifying the existing object
    public void setSpillOutput()
    {
        step = AggregationNode.Step.partialOutput(step);
    }

    public Type getSpillType()
    {
        return intermediateType;
    }
}
