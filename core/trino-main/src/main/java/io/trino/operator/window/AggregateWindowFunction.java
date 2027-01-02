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
    private boolean hasExactRemoval;
    private int currentStart;
    private int currentEnd;

    // A removable accumulator may hold [currentStart, currentEnd] minus a hole, except for
    // holeKeptRow (EXCLUDE TIES). Exact accumulators slide the surviving intervals directly.
    // Others restore the hole before sliding. An empty hole has holeStart > holeEnd.
    private int holeStart;
    private int holeEnd = -1;
    private int holeKeptRow = -1;

    // A rebuilt excluded frame that cannot be reused has no contiguous bounds to restore.
    private boolean accumulatorHasExcludedFrame;

    // set after the first frame of the partition is built
    private boolean hasBuiltFrame;

    // the number of rows of the partition that were processed
    private int processedRows;

    // Set after the first row of a partition. Before that, the accumulator already holds an empty frame, but no row has used it.
    private boolean hasPreviousRow;

    // Scratch buffers (at most 3 surviving intervals per frame, at most 6 diff intervals) for excluded-frame sliding
    private final int[] oldStarts = new int[3];
    private final int[] oldEnds = new int[3];
    private final int[] newStarts = new int[3];
    private final int[] newEnds = new int[3];
    private final int[] removeStarts = new int[6];
    private final int[] removeEnds = new int[6];
    private final int[] addStarts = new int[6];
    private final int[] addEnds = new int[6];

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
            createAccumulator();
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

        if (hasHole && hasExactRemoval) {
            updateExcludedAccumulator(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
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

    private void updateExcludedAccumulator(int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        if (frameStart == currentStart
                && frameEnd == currentEnd
                && excludedStart == holeStart
                && excludedEnd == holeEnd
                && keptRow == holeKeptRow) {
            return;
        }
        if (!hasReusableState()) {
            buildExcludedFrame(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
            return;
        }
        // Fast path for single-row holes (such as EXCLUDE CURRENT ROW) without interval-array diffing
        if (currentStart >= 0
                && frameStart >= 0
                && holeStart == holeEnd
                && holeKeptRow < 0
                && excludedStart == excludedEnd
                && keptRow < 0) {
            updateSingleRowExcludedAccumulator(frameStart, frameEnd, excludedStart);
            return;
        }
        int newCount = survivingIntervals(frameStart, frameEnd, excludedStart, excludedEnd, keptRow, newStarts, newEnds);
        if (newCount == 0) {
            resetAccumulator();
            // Like buildExcludedFrame, count this frame even when no rows survive. The next rebuild
            // must use the segment tree to preserve the order of floating-point additions.
            hasBuiltFrame = true;
            return;
        }
        int oldCount = survivingIntervals(currentStart, currentEnd, holeStart, holeEnd, holeKeptRow, oldStarts, oldEnds);
        if (oldCount == 0) {
            buildExcludedFrame(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
            return;
        }

        int survivingRows = intervalRows(newStarts, newEnds, newCount);
        int removeCount = subtractIntervals(oldStarts, oldEnds, oldCount, newStarts, newEnds, newCount, removeStarts, removeEnds);
        int addCount = subtractIntervals(newStarts, newEnds, newCount, oldStarts, oldEnds, oldCount, addStarts, addEnds);
        int deltaRows = intervalRows(removeStarts, removeEnds, removeCount) + intervalRows(addStarts, addEnds, addCount);

        if (shouldRebuildExcludedFrame(deltaRows, survivingRows)) {
            buildExcludedFrame(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
            return;
        }

        for (int i = 0; i < removeCount; i++) {
            if (!remove(removeStarts[i], removeEnds[i])) {
                buildExcludedFrame(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
                return;
            }
        }
        for (int i = 0; i < addCount; i++) {
            accumulate(addStarts[i], addEnds[i]);
        }
        if (!hasReusableState()) {
            buildExcludedFrame(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
            return;
        }
        currentStart = frameStart;
        currentEnd = frameEnd;
        holeStart = excludedStart;
        holeEnd = excludedEnd;
        holeKeptRow = keptRow;
    }

    private boolean shouldRebuildExcludedFrame(int deltaRows, int survivingRows)
    {
        // A one-row slide with EXCLUDE CURRENT ROW changes at most four positions.
        // Keep small deltas in place to avoid allocating a new DISTINCT hash on each row.
        return deltaRows > 4 && (deltaRows >= survivingRows || (deltaRows > 4 * WindowSegmentTree.LEAF_ROWS && canCombineWithSegmentTree()));
    }

    private void updateSingleRowExcludedAccumulator(int frameStart, int frameEnd, int excludedRow)
    {
        int survivingRows = frameEnd - frameStart;
        if (survivingRows == 0) {
            resetAccumulator();
            return;
        }
        int overlapStart = max(frameStart, currentStart);
        int overlapEnd = min(frameEnd, currentEnd);
        if (overlapStart > overlapEnd) {
            buildExcludedFrame(frameStart, frameEnd, excludedRow, excludedRow, -1);
            return;
        }
        int deltaBound = (overlapStart - currentStart)
                + (currentEnd - overlapEnd)
                + max(0, currentStart - frameStart)
                + max(0, frameEnd - currentEnd)
                + 2;
        if (shouldRebuildExcludedFrame(deltaBound, survivingRows)) {
            buildExcludedFrame(frameStart, frameEnd, excludedRow, excludedRow, -1);
            return;
        }

        int previousExcludedRow = holeStart;
        if (!removeRangeSkipping(currentStart, min(currentEnd, frameStart - 1), previousExcludedRow)
                || !removeRangeSkipping(max(currentStart, frameEnd + 1), currentEnd, previousExcludedRow)
                || (excludedRow >= currentStart && excludedRow <= currentEnd && excludedRow != previousExcludedRow && !remove(excludedRow, excludedRow))) {
            buildExcludedFrame(frameStart, frameEnd, excludedRow, excludedRow, -1);
            return;
        }

        accumulateRangeSkipping(frameStart, min(frameEnd, currentStart - 1), excludedRow);
        if (previousExcludedRow >= frameStart && previousExcludedRow <= frameEnd && previousExcludedRow != excludedRow) {
            accumulate(previousExcludedRow, previousExcludedRow);
        }
        accumulateRangeSkipping(max(frameStart, currentEnd + 1), frameEnd, excludedRow);

        if (!hasReusableState()) {
            buildExcludedFrame(frameStart, frameEnd, excludedRow, excludedRow, -1);
            return;
        }
        currentStart = frameStart;
        currentEnd = frameEnd;
        holeStart = excludedRow;
        holeEnd = excludedRow;
        holeKeptRow = -1;
    }

    private boolean removeRangeSkipping(int start, int end, int skip)
    {
        if (start > end) {
            return true;
        }
        if (skip < start || skip > end) {
            return remove(start, end);
        }
        return (start > skip - 1 || remove(start, skip - 1))
                && (skip + 1 > end || remove(skip + 1, end));
    }

    private void accumulateRangeSkipping(int start, int end, int skip)
    {
        if (start > end) {
            return;
        }
        if (skip < start || skip > end) {
            accumulate(start, end);
            return;
        }
        if (start <= skip - 1) {
            accumulate(start, skip - 1);
        }
        if (skip + 1 <= end) {
            accumulate(skip + 1, end);
        }
    }

    private static int survivingIntervals(int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow, int[] starts, int[] ends)
    {
        if (frameStart < 0) {
            return 0;
        }
        if (excludedStart > excludedEnd) {
            starts[0] = frameStart;
            ends[0] = frameEnd;
            return 1;
        }
        int count = 0;
        if (frameStart <= excludedStart - 1) {
            starts[count] = frameStart;
            ends[count] = excludedStart - 1;
            count++;
        }
        if (keptRow >= excludedStart && keptRow <= excludedEnd) {
            starts[count] = keptRow;
            ends[count] = keptRow;
            count++;
        }
        if (excludedEnd + 1 <= frameEnd) {
            starts[count] = excludedEnd + 1;
            ends[count] = frameEnd;
            count++;
        }
        return count;
    }

    private static int subtractIntervals(
            int[] aStarts,
            int[] aEnds,
            int aCount,
            int[] bStarts,
            int[] bEnds,
            int bCount,
            int[] outStarts,
            int[] outEnds)
    {
        int outCount = 0;
        int j = 0;
        for (int i = 0; i < aCount; i++) {
            int intervalStart = aStarts[i];
            int intervalEnd = aEnds[i];
            while (j < bCount && bEnds[j] < intervalStart) {
                j++;
            }
            while (j < bCount && bStarts[j] <= intervalEnd) {
                if (bStarts[j] > intervalStart) {
                    outStarts[outCount] = intervalStart;
                    outEnds[outCount] = bStarts[j] - 1;
                    outCount++;
                }
                if (bEnds[j] >= intervalEnd) {
                    intervalStart = intervalEnd + 1;
                    break;
                }
                intervalStart = bEnds[j] + 1;
                j++;
            }
            if (intervalStart <= intervalEnd) {
                outStarts[outCount] = intervalStart;
                outEnds[outCount] = intervalEnd;
                outCount++;
            }
        }
        return outCount;
    }

    private static int intervalRows(int[] starts, int[] ends, int count)
    {
        int rows = 0;
        for (int i = 0; i < count; i++) {
            rows += ends[i] - starts[i] + 1;
        }
        return rows;
    }

    private void buildExcludedFrame(int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        resetAccumulator();
        // Accumulate the surviving positions in frame order so that order-sensitive aggregates (e.g. array_agg)
        // see them in the right order: the positions before the excluded range, then the kept row (EXCLUDE TIES),
        // which sits within the excluded range, then the positions after the excluded range.
        // Use the segment tree for combinable aggregates even on the first excluded frame
        // so peer rows with the same frame round identically.
        if (frameStart <= excludedStart - 1) {
            accumulateWithSegmentTree(frameStart, excludedStart - 1);
        }
        if (keptRow >= 0) {
            accumulate(keptRow, keptRow);
        }
        if (excludedEnd + 1 <= frameEnd) {
            accumulateWithSegmentTree(excludedEnd + 1, frameEnd);
        }
        if (hasRemoveInput && hasExactRemoval) {
            currentStart = frameStart;
            currentEnd = frameEnd;
            holeStart = excludedStart;
            holeEnd = excludedEnd;
            holeKeptRow = keptRow;
        }
        else {
            accumulatorHasExcludedFrame = true;
        }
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

            // A backward jump can keep the entire previous frame but add a large prefix.
            // Reuse the segment tree instead of repeatedly scanning those rows.
            int overlap = overlapEnd - overlapStart + 1;
            int addedRows = frameEnd - frameStart + 1 - overlap;
            boolean largeAddition = addedRows > overlap || addedRows > 4 * WindowSegmentTree.LEAF_ROWS;
            if (overlap > prefixRemoveLength + suffixRemoveLength && !(largeAddition && canCombineWithSegmentTree())) {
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
        if (canCombineWithSegmentTree()) {
            segmentTree.addInput((CombinableWindowAccumulator) accumulator, start, end);
        }
        else {
            accumulate(start, end);
        }
    }

    private boolean canCombineWithSegmentTree()
    {
        return accumulator instanceof CombinableWindowAccumulator combinableAccumulator
                && combinableAccumulator.shouldCombine(windowIndex);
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

    private void createAccumulator()
    {
        accumulator = accumulatorFactory.get();
        if (accumulator instanceof ReusableWindowAccumulator reusableAccumulator) {
            checkReusableState = true;
            hasExactRemoval = reusableAccumulator.hasExactRemoval();
        }
        else {
            checkReusableState = false;
            hasExactRemoval = false;
        }
    }

    private void resetAccumulator()
    {
        // currentStart >= 0 means the accumulator holds a contiguous frame; accumulatorHasExcludedFrame means it
        // holds a non-contiguous (EXCLUDE) frame while currentStart is -1. Either way there is state to discard.
        if (currentStart >= 0 || accumulatorHasExcludedFrame) {
            createAccumulator();
            currentStart = -1;
            currentEnd = -1;
            accumulatorHasExcludedFrame = false;
            clearHole();
        }
    }
}
