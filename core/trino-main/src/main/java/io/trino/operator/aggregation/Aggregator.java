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

import com.google.common.primitives.Ints;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.UpdateMemory;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public class Aggregator
{
    private final Supplier<Accumulator> accumulatorSupplier;
    private final Step step;
    private final Type intermediateType;
    private final Type finalType;
    private final int[] inputChannels;
    private final OptionalInt maskChannel;
    private final AggregationMaskBuilder maskBuilder;
    private final AggregationMetrics metrics;

    private Accumulator accumulator;

    public Aggregator(
            Supplier<Accumulator> accumulatorSupplier,
            Step step,
            Type intermediateType,
            Type finalType,
            List<Integer> inputChannels,
            OptionalInt maskChannel,
            AggregationMaskBuilder maskBuilder,
            AggregationMetrics metrics)
    {
        this.accumulatorSupplier = requireNonNull(accumulatorSupplier, "accumulatorSupplier is null");
        this.step = requireNonNull(step, "step is null");
        this.intermediateType = requireNonNull(intermediateType, "intermediateType is null");
        this.finalType = requireNonNull(finalType, "finalType is null");
        this.inputChannels = Ints.toArray(requireNonNull(inputChannels, "inputChannels is null"));
        this.maskChannel = requireNonNull(maskChannel, "maskChannel is null");
        this.maskBuilder = requireNonNull(maskBuilder, "maskBuilder is null");
        this.metrics = requireNonNull(metrics, "metrics is null");
        checkArgument(step.isInputRaw() || inputChannels.size() == 1, "expected 1 input channel for intermediate aggregation");

        this.accumulator = requireNonNull(accumulatorSupplier.get(), "accumulator is null");
    }

    /**
     * Replaces the accumulator with a new, empty one, so that the aggregator can be used for another group.
     */
    public void reset()
    {
        accumulator = requireNonNull(accumulatorSupplier.get(), "accumulator is null");
    }

    public Type getType()
    {
        if (step.isOutputPartial()) {
            return intermediateType;
        }
        return finalType;
    }

    public void processPage(Page page)
    {
        if (step.isInputRaw()) {
            Page arguments = page.getColumns(inputChannels);
            AggregationMask mask = buildAggregationMask(page, arguments);
            if (mask.isSelectNone()) {
                return;
            }
            long start = System.nanoTime();
            accumulator.addInput(arguments, mask);
            metrics.recordAccumulatorUpdateTimeSince(start);
        }
        else {
            long start = System.nanoTime();
            accumulator.addIntermediate(page.getBlock(inputChannels[0]));
            metrics.recordAccumulatorUpdateTimeSince(start);
        }
    }

    /**
     * Adds the page without recording the time, for a caller that calls this for many small pages and records their total time itself.
     */
    public void processPageUntimed(Page page)
    {
        if (step.isInputRaw()) {
            Page arguments = page.getColumns(inputChannels);
            AggregationMask mask = buildAggregationMask(page, arguments);
            if (!mask.isSelectNone()) {
                accumulator.addInput(arguments, mask);
            }
        }
        else {
            accumulator.addIntermediate(page.getBlock(inputChannels[0]));
        }
    }

    private AggregationMask buildAggregationMask(Page page, Page arguments)
    {
        Optional<Block> maskBlock = Optional.empty();
        if (maskChannel.isPresent()) {
            maskBlock = Optional.of(page.getBlock(maskChannel.orElseThrow()));
        }
        return maskBuilder.buildAggregationMask(arguments, maskBlock);
    }

    public boolean prepareFinal(UpdateMemory updateMemory)
    {
        return accumulator.prepareFinal(updateMemory);
    }

    public void evaluate(BlockBuilder blockBuilder)
    {
        if (step.isOutputPartial()) {
            accumulator.evaluateIntermediate(blockBuilder);
        }
        else {
            accumulator.evaluateFinal(blockBuilder);
        }
    }

    public long getEstimatedSize()
    {
        return accumulator.getEstimatedSize() + maskBuilder.getRetainedSizeInBytes();
    }
}
