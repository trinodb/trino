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

import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.Type;
import io.trino.type.BlockTypeOperators;
import io.trino.type.BlockTypeOperators.ValueBlockPositionComparison;
import it.unimi.dsi.fastutil.ints.IntArrayFIFOQueue;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// Computes `min` or `max` over the window frame in amortized constant time per row while both frame
/// ends move forward. The function tracks the best row, not a copy of its value. As in the `min` and
/// `max` aggregations, nulls are ignored and the earliest of equal values is the result. When the best
/// row of the frame is excluded, the function scans the frame for the best of the other rows. All row
/// ranges are inclusive.
public class MinMaxWindowFunction
        implements WindowFunction
{
    private final ValueBlockPositionComparison comparison;
    private final boolean min;

    private InternalWindowIndex windowIndex;

    // the contiguous frame last processed (before any exclusion), or -1 when there is none
    private int currentStart = -1;
    private int currentEnd = -1;

    // the best row of the current frame and its value, or -1 and null when the frame has no non-null row
    private int bestPosition = -1;
    private ValueBlock bestBlock;
    private int bestBlockPosition = -1;

    // The best row of the current frame, followed by the rows that become the best row as the rows before
    // them leave the frame. Maintaining this is not free, so it starts only once a best row leaves the
    // frame, which never happens for a frame that only grows. Null or empty when not in use.
    // TODO: report the size to the memory context, as it can grow with the number of rows in the frame
    private IntArrayFIFOQueue candidates;

    /// @param comparison the comparison from [#selectComparison]
    public MinMaxWindowFunction(ValueBlockPositionComparison comparison, boolean min)
    {
        this.comparison = requireNonNull(comparison, "comparison is null");
        this.min = min;
    }

    /// Returns the comparison that the `min` or `max` aggregation uses, so that NaN is only the result
    /// when there is no other value.
    public static ValueBlockPositionComparison selectComparison(BlockTypeOperators blockTypeOperators, Type type, boolean min)
    {
        if (min) {
            return blockTypeOperators.getValueBlockComparisonUnorderedLastOperator(type);
        }
        return blockTypeOperators.getValueBlockComparisonUnorderedFirstOperator(type);
    }

    @Override
    public void reset(WindowIndex windowIndex)
    {
        this.windowIndex = (InternalWindowIndex) windowIndex;
        resetFrame();
        candidates = null;
    }

    @Override
    public void processRow(BlockBuilder output, int peerGroupStart, int peerGroupEnd, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        if (frameStart < 0) {
            // empty frame
            resetFrame();
            output.appendNull();
            return;
        }

        checkArgument(frameEnd >= frameStart, "frameEnd is before frameStart");
        updateFrame(frameStart, frameEnd);

        if (bestPosition < 0) {
            output.appendNull();
        }
        else if (isExcluded(bestPosition, excludedStart, excludedEnd, keptRow)) {
            appendBestNotExcluded(output, frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
        }
        else {
            output.append(bestBlock, bestBlockPosition);
        }
    }

    private void updateFrame(int frameStart, int frameEnd)
    {
        if (frameStart < currentStart || frameEnd < currentEnd || frameStart > currentEnd) {
            // the frame moved backwards, or has no rows in common with the current frame
            resetFrame();
            updateBest(frameStart, frameEnd);
        }
        else if (candidates != null && !candidates.isEmpty()) {
            while (!candidates.isEmpty() && candidates.firstInt() < frameStart) {
                candidates.dequeueInt();
            }
            addCandidates(currentEnd + 1, frameEnd);
        }
        else if (bestPosition < 0 || bestPosition >= frameStart) {
            updateBest(currentEnd + 1, frameEnd);
        }
        else {
            // the best row left the frame
            if (candidates == null) {
                candidates = new IntArrayFIFOQueue();
            }
            addCandidates(frameStart, frameEnd);
        }
        currentStart = frameStart;
        currentEnd = frameEnd;
    }

    private void resetFrame()
    {
        currentStart = -1;
        currentEnd = -1;
        clearBest();
        if (candidates != null) {
            candidates.clear();
        }
    }

    private void clearBest()
    {
        bestPosition = -1;
        bestBlock = null;
        bestBlockPosition = -1;
    }

    /// Updates the best row with the rows from `start` to `end`, which must follow it in the frame.
    private void updateBest(int start, int end)
    {
        for (int position = start; position <= end; position++) {
            Block rawBlock = windowIndex.getRawBlock(0, position);
            ValueBlock block = rawBlock.getUnderlyingValueBlock();
            int blockPosition = valuePosition(rawBlock, position);
            if (block.isNull(blockPosition)) {
                continue;
            }
            if (bestPosition < 0 || isBetter(block, blockPosition, bestBlock, bestBlockPosition)) {
                bestPosition = position;
                bestBlock = block;
                bestBlockPosition = blockPosition;
            }
        }
    }

    /// Adds the rows from `start` to `end` to the candidates, and makes the first candidate the best row.
    private void addCandidates(int start, int end)
    {
        for (int position = start; position <= end; position++) {
            Block rawBlock = windowIndex.getRawBlock(0, position);
            ValueBlock block = rawBlock.getUnderlyingValueBlock();
            int blockPosition = valuePosition(rawBlock, position);
            if (block.isNull(blockPosition)) {
                continue;
            }
            // a row cannot be the best row once a better row follows it
            while (!candidates.isEmpty()) {
                int last = candidates.lastInt();
                Block rawLastBlock = windowIndex.getRawBlock(0, last);
                if (!isBetter(block, blockPosition, rawLastBlock.getUnderlyingValueBlock(), valuePosition(rawLastBlock, last))) {
                    break;
                }
                candidates.dequeueLastInt();
            }
            candidates.enqueue(position);
        }

        if (candidates.isEmpty()) {
            clearBest();
        }
        else if (candidates.firstInt() != bestPosition) {
            bestPosition = candidates.firstInt();
            Block rawBlock = windowIndex.getRawBlock(0, bestPosition);
            bestBlock = rawBlock.getUnderlyingValueBlock();
            bestBlockPosition = valuePosition(rawBlock, bestPosition);
        }
    }

    /// Appends the best of the rows that are not excluded. This leaves the best row of the whole frame
    /// alone, as later frames still need it.
    private void appendBestNotExcluded(BlockBuilder output, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        ValueBlock bestNotExcludedBlock = null;
        int bestNotExcludedBlockPosition = -1;
        for (int position = frameStart; position <= frameEnd; position++) {
            if (isExcluded(position, excludedStart, excludedEnd, keptRow)) {
                continue;
            }
            Block rawBlock = windowIndex.getRawBlock(0, position);
            ValueBlock block = rawBlock.getUnderlyingValueBlock();
            int blockPosition = valuePosition(rawBlock, position);
            if (block.isNull(blockPosition)) {
                continue;
            }
            if (bestNotExcludedBlock == null || isBetter(block, blockPosition, bestNotExcludedBlock, bestNotExcludedBlockPosition)) {
                bestNotExcludedBlock = block;
                bestNotExcludedBlockPosition = blockPosition;
            }
        }

        if (bestNotExcludedBlock == null) {
            output.appendNull();
        }
        else {
            output.append(bestNotExcludedBlock, bestNotExcludedBlockPosition);
        }
    }

    private int valuePosition(Block rawBlock, int position)
    {
        return rawBlock.getUnderlyingValuePosition(windowIndex.getRawBlockPosition(position));
    }

    private static boolean isExcluded(int position, int excludedStart, int excludedEnd, int keptRow)
    {
        return position >= excludedStart && position <= excludedEnd && position != keptRow;
    }

    private boolean isBetter(ValueBlock block, int blockPosition, ValueBlock otherBlock, int otherBlockPosition)
    {
        long result = comparison.compare(block, blockPosition, otherBlock, otherBlockPosition);
        if (min) {
            return result < 0;
        }
        return result > 0;
    }
}
