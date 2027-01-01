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

import com.google.common.annotations.VisibleForTesting;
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

/// Computes `min` or `max` in amortized constant time per row while both frame ends move forward.
/// Tracks the best row of the frame, ignoring nulls and preferring the earliest of equal values.
/// When that row is excluded, two more trackers find the best rows before and after the exclusion.
///
/// Once a tracker scans more than twice the partition size starting with its first backward move,
/// a segment tree answers all remaining nonempty frames, including exclusions, in logarithmic time.
/// All row ranges are inclusive.
public class MinMaxWindowFunction
        implements WindowFunction
{
    // Two entries per row must fit within jdk.internal.util.ArraysSupport#SOFT_MAX_ARRAY_LENGTH.
    // Larger partitions continue rescanning.
    private static final int MAX_SEGMENT_TREE_PARTITION_SIZE = (Integer.MAX_VALUE - 8) / 2;

    private final ValueBlockPositionComparison comparison;
    private final boolean min;

    private InternalWindowIndex windowIndex;

    // Best row of the full contiguous frame [frameStart, frameEnd], ignoring any exclusion
    private final RangeBest frameBest = new RangeBest();
    // Best rows before [frameStart, excludedStart - 1] and after [excludedEnd + 1, frameEnd] the excluded
    // range, advanced only on rows where the frame's best row is excluded
    private final RangeBest beforeExcluded = new RangeBest();
    private final RangeBest afterExcluded = new RangeBest();

    // TODO: report the size to the memory context, as it scales with partition size
    private SegmentTree segmentTree;

    // Release partition state after the last row, before the next partition is loaded.
    private int processedRows;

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

    @VisibleForTesting
    boolean hasSegmentTree()
    {
        return segmentTree != null;
    }

    @Override
    public void reset(WindowIndex windowIndex)
    {
        this.windowIndex = (InternalWindowIndex) windowIndex;
        processedRows = 0;
        clearPartitionState();
    }

    private void clearPartitionState()
    {
        frameBest.reset();
        beforeExcluded.reset();
        afterExcluded.reset();
        segmentTree = null;
    }

    @Override
    public void processRow(BlockBuilder output, int peerGroupStart, int peerGroupEnd, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        if (frameStart < 0) {
            // empty frame
            output.appendNull();
        }
        else {
            checkArgument(frameEnd >= frameStart, "frameEnd is before frameStart");
            if (segmentTree == null && !tryAppendBest(output, frameStart, frameEnd, excludedStart, excludedEnd, keptRow)) {
                clearPartitionState();
                segmentTree = new SegmentTree();
            }
            if (segmentTree != null) {
                segmentTree.appendBest(output, frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
            }
        }

        processedRows++;
        if (processedRows == windowIndex.size()) {
            // this was the last row, so do not keep the memory of this partition while the next one is loaded
            clearPartitionState();
        }
    }

    /// Returns false without writing output if any tracker exceeds its scan budget.
    private boolean tryAppendBest(BlockBuilder output, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        if (!frameBest.update(frameStart, frameEnd)) {
            return false;
        }
        if (frameBest.bestPosition() < 0) {
            output.appendNull();
            return true;
        }
        if (!isExcluded(frameBest.bestPosition(), excludedStart, excludedEnd, keptRow)) {
            output.append(frameBest.bestBlock(), frameBest.bestBlockPosition());
            return true;
        }

        ValueBlock bestBlock = null;
        int bestBlockPosition = -1;

        if (frameStart < excludedStart) {
            if (!beforeExcluded.update(frameStart, excludedStart - 1)) {
                return false;
            }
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
            if (!afterExcluded.update(excludedEnd + 1, frameEnd)) {
                return false;
            }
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
        return true;
    }

    // Each node stores the best row or -1 for an all-null range. WindowSegmentTree stores accumulators.
    private final class SegmentTree
    {
        private final int[] tree;

        public SegmentTree()
        {
            int size = windowIndex.size();
            tree = new int[2 * size];
            for (int position = 0; position < size; position++) {
                tree[size + position] = windowIndex.isNull(0, position) ? -1 : position;
            }
            for (int i = size - 1; i >= 1; i--) {
                tree[i] = betterPosition(tree[i << 1], tree[(i << 1) | 1]);
            }
        }

        public void appendBest(BlockBuilder output, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
        {
            if (excludedStart > excludedEnd) {
                appendPosition(output, query(frameStart, frameEnd));
                return;
            }

            int bestPosition = -1;
            if (frameStart < excludedStart) {
                bestPosition = query(frameStart, excludedStart - 1);
            }
            if (keptRow >= 0) {
                bestPosition = betterPosition(bestPosition, tree[windowIndex.size() + keptRow]);
            }
            if (excludedEnd < frameEnd) {
                bestPosition = betterPosition(bestPosition, query(excludedEnd + 1, frameEnd));
            }
            appendPosition(output, bestPosition);
        }

        private int query(int start, int end)
        {
            int size = windowIndex.size();
            if (start == end) {
                return tree[start + size];
            }

            int bestPosition = -1;
            ValueBlock bestBlock = null;
            int bestBlockPosition = -1;

            int left = start + size;
            int right = end + size + 1;
            while (left < right) {
                int candidate;
                if ((left & 1) != 0) {
                    candidate = tree[left++];
                }
                else if ((right & 1) != 0) {
                    candidate = tree[--right];
                }
                else {
                    left >>>= 1;
                    right >>>= 1;
                    continue;
                }
                if (candidate >= 0) {
                    Block rawBlock = windowIndex.getRawBlock(0, candidate);
                    ValueBlock block = rawBlock.getUnderlyingValueBlock();
                    int blockPosition = valuePosition(rawBlock, candidate);
                    if (bestPosition < 0 || isBetterOrEarlier(block, blockPosition, candidate, bestBlock, bestBlockPosition, bestPosition)) {
                        bestPosition = candidate;
                        bestBlock = block;
                        bestBlockPosition = blockPosition;
                    }
                }
            }
            return bestPosition;
        }

        private void appendPosition(BlockBuilder output, int position)
        {
            if (position < 0) {
                output.appendNull();
                return;
            }
            windowIndex.appendTo(0, position, output);
        }

        private int betterPosition(int left, int right)
        {
            if (left < 0) {
                return right;
            }
            if (right < 0) {
                return left;
            }
            Block leftRaw = windowIndex.getRawBlock(0, left);
            Block rightRaw = windowIndex.getRawBlock(0, right);
            if (isBetterOrEarlier(
                    leftRaw.getUnderlyingValueBlock(),
                    valuePosition(leftRaw, left),
                    left,
                    rightRaw.getUnderlyingValueBlock(),
                    valuePosition(rightRaw, right),
                    right)) {
                return left;
            }
            return right;
        }

        private boolean isBetterOrEarlier(ValueBlock block, int blockPosition, int position, ValueBlock otherBlock, int otherBlockPosition, int otherPosition)
        {
            long result = comparison.compare(block, blockPosition, otherBlock, otherBlockPosition);
            if (result == 0) {
                return position < otherPosition;
            }
            return isBetterResult(result);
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
        return isBetterResult(comparison.compare(block, blockPosition, otherBlock, otherBlockPosition));
    }

    private boolean isBetterResult(long comparisonResult)
    {
        return min ? comparisonResult < 0 : comparisonResult > 0;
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

        // Set once either bound moves backwards; tracks rows scanned afterwards so a rare or tiny
        // backward jump does not pay to build a segment tree while sustained non-monotonicity does.
        private boolean hasBackwardMove;
        private long nonMonotonicScannedRows;

        // The best row of the current range, followed by the rows that become the best row as the rows before
        // them leave the range. Maintaining this is not free, so it starts only once a best row leaves the
        // range, which never happens for a range that only grows. Null or empty when not in use.
        // TODO: report the size to the memory context, as it can grow with the number of rows in the frame
        private IntArrayFIFOQueue candidates;

        public void reset()
        {
            clear();
            candidates = null;
            hasBackwardMove = false;
            nonMonotonicScannedRows = 0;
        }

        private void clear()
        {
            currentStart = -1;
            currentEnd = -1;
            clearBest();
            if (candidates != null) {
                candidates.clear();
            }
        }

        /// Updates the tracked range to `[start, end]`. Returns false without changing the tracked
        /// range if the caller should switch to the segment tree.
        public boolean update(int start, int end)
        {
            boolean movedBackward = start < currentStart || end < currentEnd;
            if (movedBackward || start > currentEnd) {
                hasBackwardMove |= movedBackward;
                if (exceedsScanBudget(end - start + 1)) {
                    return false;
                }
                clear();
                updateBest(start, end);
            }
            else if (candidates != null && !candidates.isEmpty()) {
                if (exceedsScanBudget(end - currentEnd)) {
                    return false;
                }
                while (!candidates.isEmpty() && candidates.firstInt() < start) {
                    candidates.dequeueInt();
                }
                addCandidates(currentEnd + 1, end);
            }
            else if (bestPosition < 0 || bestPosition >= start) {
                if (exceedsScanBudget(end - currentEnd)) {
                    return false;
                }
                updateBest(currentEnd + 1, end);
            }
            else {
                // the best row left the range
                if (exceedsScanBudget(end - start + 1)) {
                    return false;
                }
                if (candidates == null) {
                    candidates = new IntArrayFIFOQueue();
                }
                addCandidates(start, end);
            }
            currentStart = start;
            currentEnd = end;
            return true;
        }

        private boolean exceedsScanBudget(int scanCount)
        {
            if (!hasBackwardMove || scanCount <= 0) {
                return false;
            }
            nonMonotonicScannedRows += scanCount;
            return windowIndex.size() <= MAX_SEGMENT_TREE_PARTITION_SIZE && nonMonotonicScannedRows > 2L * windowIndex.size();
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
