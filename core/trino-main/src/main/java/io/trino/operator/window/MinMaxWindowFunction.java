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
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.Type;
import io.trino.type.BlockTypeOperators;
import io.trino.type.BlockTypeOperators.ValueBlockPositionComparison;
import it.unimi.dsi.fastutil.ints.IntArrayFIFOQueue;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static java.util.Objects.requireNonNull;

/// Computes `min` or `max` over the window frame in amortized constant time per row while both frame
/// ends move forward. The function tracks the best row, not a copy of its value. As in the `min` and
/// `max` aggregations, nulls are ignored and the earliest of equal values is the result. When the best
/// row of the frame is excluded, the function tracks the best rows before and after the excluded range
/// the same way, advancing those trackers only on rows where the frame's best row is excluded. All row
/// ranges are inclusive.
public class MinMaxWindowFunction
        implements MemoryTrackingWindowFunction
{
    private static final int CANDIDATES_INSTANCE_SIZE = instanceSize(IntArrayFIFOQueue.class);

    private final ValueBlockPositionComparison comparison;
    private final boolean min;

    private InternalWindowIndex windowIndex;

    // Best row of the full contiguous frame [frameStart, frameEnd], ignoring any exclusion
    private final RangeBest frameBest = new RangeBest();
    // Best rows before [frameStart, excludedStart - 1] and after [excludedEnd + 1, frameEnd] the excluded
    // range, advanced only on rows where the frame's best row is excluded
    private final RangeBest beforeExcluded = new RangeBest();
    private final RangeBest afterExcluded = new RangeBest();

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
    public long getEstimatedSize()
    {
        return frameBest.getEstimatedSize() + beforeExcluded.getEstimatedSize() + afterExcluded.getEstimatedSize();
    }

    @Override
    public void release()
    {
        frameBest.reset();
        beforeExcluded.reset();
        afterExcluded.reset();
    }

    @Override
    public void reset(WindowIndex windowIndex)
    {
        this.windowIndex = (InternalWindowIndex) windowIndex;
        frameBest.reset();
        beforeExcluded.reset();
        afterExcluded.reset();
    }

    @Override
    public void processRow(BlockBuilder output, int peerGroupStart, int peerGroupEnd, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        if (frameStart < 0) {
            // empty frame
            frameBest.clear();
            output.appendNull();
            return;
        }

        checkArgument(frameEnd >= frameStart, "frameEnd is before frameStart");
        frameBest.update(frameStart, frameEnd);

        if (frameBest.bestPosition() < 0) {
            output.appendNull();
        }
        else if (isExcluded(frameBest.bestPosition(), excludedStart, excludedEnd, keptRow)) {
            appendBestNotExcluded(output, frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
        }
        else {
            output.append(frameBest.bestBlock(), frameBest.bestBlockPosition());
        }
    }

    /// Appends the best of the rows that are not excluded. This leaves the best row of the whole frame
    /// alone, as later frames still need it.
    private void appendBestNotExcluded(BlockBuilder output, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        ValueBlock bestBlock = null;
        int bestBlockPosition = -1;

        if (frameStart < excludedStart) {
            beforeExcluded.update(frameStart, excludedStart - 1);
            if (beforeExcluded.bestPosition() >= 0) {
                bestBlock = beforeExcluded.bestBlock();
                bestBlockPosition = beforeExcluded.bestBlockPosition();
            }
        }

        if (keptRow >= 0) {
            Block rawBlock = windowIndex.getRawBlock(0, keptRow);
            ValueBlock block = rawBlock.getUnderlyingValueBlock();
            int blockPosition = valuePosition(rawBlock, keptRow);
            if (!block.isNull(blockPosition) && (bestBlock == null || isBetter(block, blockPosition, bestBlock, bestBlockPosition))) {
                bestBlock = block;
                bestBlockPosition = blockPosition;
            }
        }

        if (excludedEnd < frameEnd) {
            afterExcluded.update(excludedEnd + 1, frameEnd);
            if (afterExcluded.bestPosition() >= 0 && (bestBlock == null || isBetter(afterExcluded.bestBlock(), afterExcluded.bestBlockPosition(), bestBlock, bestBlockPosition))) {
                bestBlock = afterExcluded.bestBlock();
                bestBlockPosition = afterExcluded.bestBlockPosition();
            }
        }

        if (bestBlock == null) {
            output.appendNull();
        }
        else {
            output.append(bestBlock, bestBlockPosition);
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

    private final class RangeBest
    {
        // the contiguous range last processed, or -1 when there is none
        private int currentStart = -1;
        private int currentEnd = -1;

        // the best row of the current range and its value, or -1 and null when the range has no non-null row
        private int bestPosition = -1;
        private ValueBlock bestBlock;
        private int bestBlockPosition = -1;

        // The best row of the current range, followed by the rows that become the best row as the rows before
        // them leave the range. Maintaining this is not free, so it starts only once a best row leaves the
        // range, which never happens for a range that only grows. Null or empty when not in use.
        private IntArrayFIFOQueue candidates;

        public long getEstimatedSize()
        {
            return candidates == null ? 0 : CANDIDATES_INSTANCE_SIZE + sizeOfIntArray(candidates.capacity());
        }

        public void reset()
        {
            clear();
            candidates = null;
        }

        public void clear()
        {
            currentStart = -1;
            currentEnd = -1;
            clearBest();
            if (candidates != null) {
                candidates.clear();
            }
        }

        public void update(int start, int end)
        {
            if (start < currentStart || end < currentEnd || start > currentEnd) {
                // the range moved backwards, or has no rows in common with the current range
                clear();
                updateBest(start, end);
            }
            else if (candidates != null && !candidates.isEmpty()) {
                while (!candidates.isEmpty() && candidates.firstInt() < start) {
                    candidates.dequeueInt();
                }
                addCandidates(currentEnd + 1, end);
            }
            else if (bestPosition < 0 || bestPosition >= start) {
                updateBest(currentEnd + 1, end);
            }
            else {
                // the best row left the range
                if (candidates == null) {
                    candidates = new IntArrayFIFOQueue();
                }
                addCandidates(start, end);
            }
            currentStart = start;
            currentEnd = end;
        }

        public int bestPosition()
        {
            return bestPosition;
        }

        public ValueBlock bestBlock()
        {
            return bestBlock;
        }

        public int bestBlockPosition()
        {
            return bestBlockPosition;
        }

        private void clearBest()
        {
            bestPosition = -1;
            bestBlock = null;
            bestBlockPosition = -1;
        }

        /// Updates the best row with the rows from `start` to `end`, which must follow it in the range.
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
    }
}
