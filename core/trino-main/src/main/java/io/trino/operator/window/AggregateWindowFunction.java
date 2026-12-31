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
package io.trino.operator.window;

import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.function.Supplier;

import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

public class AggregateWindowFunction
        implements SharedFrameWindowFunction
{
    private final Supplier<WindowAccumulator> accumulatorFactory;
    private final boolean hasRemoveInput;
    private final WindowSegmentTree segmentTree;
    private final Type outputType;

    private WindowIndex windowIndex;
    private WindowAccumulator accumulator;
    private boolean checkReusableState;
    private int currentStart;
    private int currentEnd;

    // When a hole is applied to a removable accumulator (see processRow), the accumulator holds the
    // contiguous [currentStart, currentEnd] with these positions removed (the EXCLUDE hole), except for
    // holeKeptRow, which lies within the hole and is retained (EXCLUDE TIES). The hole is restorable:
    // adding the removed positions back yields the contiguous frame, so consecutive excluded frames
    // slide incrementally instead of rebuilding. holeStart > holeEnd means no hole is applied.
    private int holeStart;
    private int holeEnd = -1;
    private int holeKeptRow = -1;

    // set when the accumulator holds a non-contiguous frame that was rebuilt from scratch (a hole on an
    // accumulator that could not remove input, or an order-sensitive accumulator) and so cannot be
    // reused by the incremental sliding path; forces a fresh rebuild on the next row
    private boolean accumulatorHasExcludedFrame;

    // set after the first frame of the partition is built
    private boolean hasBuiltFrame;

    // the number of rows of the partition that were processed
    private int processedRows;

    // Set after the first row of a partition. Before that, the accumulator already holds an empty frame, but no row has used it.
    private boolean hasPreviousRow;

    // The result of the current accumulator, if more than one row has used it. It is backed by the result builder.
    @Nullable
    private ValueBlock result;
    @Nullable
    private BlockBuilder resultBuilder;

    public AggregateWindowFunction(Supplier<WindowAccumulator> accumulatorFactory, boolean hasRemoveInput, Type outputType)
    {
        this.accumulatorFactory = requireNonNull(accumulatorFactory, "accumulatorFactory is null");
        this.hasRemoveInput = hasRemoveInput;
        this.outputType = requireNonNull(outputType, "outputType is null");
        segmentTree = new WindowSegmentTree(accumulatorFactory);
    }

    @Override
    public void reset(WindowIndex windowIndex)
    {
        this.windowIndex = windowIndex;
        segmentTree.reset(windowIndex);
        hasBuiltFrame = false;
        processedRows = 0;
        hasPreviousRow = false;
        if (accumulator == null) {
            accumulator = accumulatorFactory.get();
            checkReusableState = accumulator instanceof ReusableWindowAccumulator;
            currentStart = -1;
            currentEnd = -1;
        }
        else {
            resetAccumulator();
        }
    }

    @Override
    public void processRow(BlockBuilder output, int peerGroupStart, int peerGroupEnd, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        processRows(output, 1, peerGroupStart, peerGroupEnd, frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
    }

    @Override
    public void processRows(BlockBuilder output, int rowCount, int peerGroupStart, int peerGroupEnd, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        boolean hasSameFrame = hasPreviousRow && excludedStart > excludedEnd && accumulatorHasFrame(frameStart, frameEnd);
        if (!hasSameFrame) {
            result = null;
            updateAccumulator(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
        }
        hasPreviousRow = true;

        if (rowCount == 1 && !hasSameFrame) {
            // the next row can have a different frame, so do not keep the result
            accumulator.output(output);
        }
        else if (rowCount == 1) {
            output.append(computeResultIfAbsent(), 0);
        }
        else {
            output.appendRepeated(computeResultIfAbsent(), 0, rowCount);
        }

        processedRows += rowCount;
        if (processedRows == windowIndex.size()) {
            // this was the last row, so do not keep the memory of this partition while the next one is loaded
            segmentTree.clear();
            result = null;
            if (!(outputType instanceof FixedWidthType)) {
                resultBuilder = null;
            }
        }
    }

    // Returns true if the accumulator holds all rows of the frame. An empty frame has a start and end of -1.
    private boolean accumulatorHasFrame(int frameStart, int frameEnd)
    {
        return frameStart == currentStart && frameEnd == currentEnd && holeStart > holeEnd && !accumulatorHasExcludedFrame;
    }

    private ValueBlock computeResultIfAbsent()
    {
        if (result == null) {
            if (resultBuilder == null) {
                resultBuilder = outputType.createBlockBuilder(null, 1);
            }
            resultBuilder.resetTo(0);
            accumulator.output(resultBuilder);
            result = resultBuilder.buildValueBlock();
        }
        return result;
    }

    private void updateAccumulator(int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        boolean hasHole = excludedStart <= excludedEnd;

        if (hasHole && !hasRemoveInput) {
            // The accumulator cannot remove input (and may be order-sensitive, e.g. array_agg), so the
            // non-contiguous frame has to be rebuilt from scratch in frame order every row.
            buildExcludedFrame(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
            return;
        }

        // Restore the accumulator to the contiguous [currentStart, currentEnd] by adding back any hole
        // applied for the previous row, so the incremental sliding logic below can treat it as contiguous.
        boolean restoredHole = false;
        if (holeStart <= holeEnd) {
            if (!hasHole && !hasReusableState()) {
                resetAccumulator();
            }
            else {
                addHole(holeStart, holeEnd, holeKeptRow);
                clearHole();
                if (!hasHole && !hasReusableState()) {
                    resetAccumulator();
                }
                else {
                    restoredHole = true;
                }
            }
        }

        if (frameStart < 0) {
            // empty frame
            resetAccumulator();
        }
        else if ((frameStart == currentStart) && (frameEnd >= currentEnd)) {
            // same or expanding frame
            accumulate(currentEnd + 1, frameEnd);
            currentEnd = frameEnd;
            if (!hasHole && restoredHole && !hasReusableState()) {
                resetNewFrame(frameStart, frameEnd);
            }
        }
        else {
            buildNewFrame(frameStart, frameEnd, hasHole);
        }

        if (hasHole) {
            // Punch the hole back out of the now-contiguous frame. This keeps common exclusion queries
            // (e.g. EXCLUDE CURRENT ROW over a fixed frame) at the cost of one hole removal per row rather
            // than a full O(frame) rebuild. If the accumulator refuses the removal, fall back to a rebuild.
            if (removeHole(excludedStart, excludedEnd, keptRow)) {
                holeStart = excludedStart;
                holeEnd = excludedEnd;
                holeKeptRow = keptRow;
            }
            else {
                buildExcludedFrame(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
            }
        }
    }

    private void buildExcludedFrame(int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        resetAccumulator();
        // Accumulate the surviving positions in frame order so that order-sensitive aggregates (e.g. array_agg)
        // see them in the right order: the positions before the excluded range, then the kept row (EXCLUDE TIES),
        // which sits within the excluded range, then the positions after the excluded range.
        // Every excluded frame uses the segment tree, even the first one, because peer rows can have the same frame.
        // An aggregation that rounds could otherwise return different results for them.
        if (frameStart <= excludedStart - 1) {
            accumulateWithSegmentTree(frameStart, excludedStart - 1);
        }
        if (keptRow >= 0) {
            accumulate(keptRow, keptRow);
        }
        if (excludedEnd + 1 <= frameEnd) {
            accumulateWithSegmentTree(excludedEnd + 1, frameEnd);
        }
        accumulatorHasExcludedFrame = true;
        hasBuiltFrame = true;
    }

    // Add back the positions of a hole [start, end] previously removed from the accumulator, skipping keptRow
    // (which was retained, so was never removed). keptRow, when >= 0, lies within [start, end].
    private void addHole(int start, int end, int keptRow)
    {
        if (keptRow >= start && keptRow <= end) {
            if (start <= keptRow - 1) {
                accumulate(start, keptRow - 1);
            }
            if (keptRow + 1 <= end) {
                accumulate(keptRow + 1, end);
            }
        }
        else {
            accumulate(start, end);
        }
    }

    // Remove the positions of a hole [start, end] from the accumulator, keeping keptRow (EXCLUDE TIES).
    // Returns false if the accumulator could not remove some position and must be rebuilt.
    private boolean removeHole(int start, int end, int keptRow)
    {
        if (keptRow >= start && keptRow <= end) {
            if (start <= keptRow - 1 && !remove(start, keptRow - 1)) {
                return false;
            }
            return keptRow + 1 > end || remove(keptRow + 1, end);
        }
        return remove(start, end);
    }

    private void clearHole()
    {
        holeStart = 0;
        holeEnd = -1;
        holeKeptRow = -1;
    }

    private void buildNewFrame(int frameStart, int frameEnd, boolean hasHole)
    {
        // With a pending exclusion, let removeHole reject a non-finite sum and rebuild just the
        // surviving rows. Rebuilding the contiguous frame first can change floating-point rounding.
        if (hasRemoveInput && (hasHole || hasReusableState())) {
            // Note that all the start/end intervals are inclusive on both ends!
            if (currentStart < 0) {
                currentStart = 0;
                currentEnd = -1;
            }
            int overlapStart = max(frameStart, currentStart);
            int overlapEnd = min(frameEnd, currentEnd);
            int prefixRemoveLength = overlapStart - currentStart;
            int suffixRemoveLength = currentEnd - overlapEnd;

            if ((overlapEnd - overlapStart + 1) > (prefixRemoveLength + suffixRemoveLength)) {
                // It's worth keeping the overlap, and removing the now-unused prefix
                if (currentStart < frameStart && !remove(currentStart, frameStart - 1)) {
                    resetNewFrame(frameStart, frameEnd);
                    return;
                }
                if (frameEnd < currentEnd && !remove(frameEnd + 1, currentEnd)) {
                    resetNewFrame(frameStart, frameEnd);
                    return;
                }
                if (frameStart < currentStart) {
                    accumulate(frameStart, currentStart - 1);
                }
                if (currentEnd < frameEnd) {
                    accumulate(currentEnd + 1, frameEnd);
                }
                if (!hasHole && !hasReusableState()) {
                    resetNewFrame(frameStart, frameEnd);
                    return;
                }
                currentStart = frameStart;
                currentEnd = frameEnd;
                return;
            }
        }

        // We couldn't or didn't want to modify the accumulation: instead, discard the current accumulation and start fresh.
        resetNewFrame(frameStart, frameEnd);
    }

    private void resetNewFrame(int frameStart, int frameEnd)
    {
        resetAccumulator();
        if (hasBuiltFrame) {
            accumulateWithSegmentTree(frameStart, frameEnd);
        }
        else {
            // The first frame does not use the segment tree, because it is often the only one: it covers the whole
            // partition, or all later frames extend it.
            accumulate(frameStart, frameEnd);
        }
        currentStart = frameStart;
        currentEnd = frameEnd;
        hasBuiltFrame = true;
    }

    // Add a range of a frame that is built from scratch, reusing the work done for earlier frames when possible.
    private void accumulateWithSegmentTree(int start, int end)
    {
        if (accumulator instanceof CombinableWindowAccumulator combinableAccumulator
                && combinableAccumulator.shouldCombine(windowIndex)) {
            segmentTree.addInput(combinableAccumulator, start, end);
        }
        else {
            accumulate(start, end);
        }
    }

    private boolean hasReusableState()
    {
        return !checkReusableState || ((ReusableWindowAccumulator) accumulator).hasReusableState();
    }

    private void accumulate(int start, int end)
    {
        accumulator.addInput(windowIndex, start, end);
    }

    private boolean remove(int start, int end)
    {
        return accumulator.removeInput(windowIndex, start, end);
    }

    private void resetAccumulator()
    {
        // currentStart >= 0 means the accumulator holds a contiguous frame; accumulatorHasExcludedFrame means it
        // holds a non-contiguous (EXCLUDE) frame while currentStart is -1. Either way there is state to discard.
        if (currentStart >= 0 || accumulatorHasExcludedFrame) {
            accumulator = accumulatorFactory.get();
            checkReusableState = accumulator instanceof ReusableWindowAccumulator;
            currentStart = -1;
            currentEnd = -1;
            accumulatorHasExcludedFrame = false;
            clearHole();
        }
    }
}
