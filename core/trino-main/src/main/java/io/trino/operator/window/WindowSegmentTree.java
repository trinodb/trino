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

import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowIndex;

import java.util.function.IntConsumer;
import java.util.function.Supplier;

import static io.airlift.slice.SizeOf.sizeOf;
import static java.lang.Integer.numberOfLeadingZeros;
import static java.lang.Integer.numberOfTrailingZeros;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.min;
import static java.util.Objects.checkFromToIndex;
import static java.util.Objects.requireNonNull;

/**
 * Aggregates of aligned blocks of partition rows, which are combined to aggregate any range of rows.
 * The lowest level has a node for each block of {@link #LEAF_ROWS} rows, and each node above covers
 * two nodes of the level below. Nodes are built when they are first used, and never change after that.
 */
final class WindowSegmentTree
{
    private static final int LEAF_ROWS = 16;

    private final Supplier<WindowAccumulator> accumulatorFactory;
    private final IntConsumer accumulatedPositionsListener;

    private WindowIndex windowIndex;
    // nodes by level and position within the level, or null when no node has been used
    private CombinableWindowAccumulator[][] nodes;
    private long estimatedSize;

    public WindowSegmentTree(Supplier<WindowAccumulator> accumulatorFactory, IntConsumer accumulatedPositionsListener)
    {
        this.accumulatorFactory = requireNonNull(accumulatorFactory, "accumulatorFactory is null");
        this.accumulatedPositionsListener = requireNonNull(accumulatedPositionsListener, "accumulatedPositionsListener is null");
    }

    public void reset(WindowIndex windowIndex)
    {
        this.windowIndex = requireNonNull(windowIndex, "windowIndex is null");
        clear();
    }

    /**
     * Drops the nodes, which can refer to the memory of the partition. They are built again if they are needed.
     */
    public void clear()
    {
        nodes = null;
        estimatedSize = 0;
    }

    public long getEstimatedSize()
    {
        return estimatedSize;
    }

    /**
     * Adds a range of rows to an accumulator. The rows are added in order, because the result of
     * some aggregations, such as min_by, depends on which of several equal rows is first.
     *
     * @param start the first position to add
     * @param end the last position to add (inclusive)
     */
    public void addInput(CombinableWindowAccumulator accumulator, int start, int end)
    {
        checkFromToIndex(start, end + 1, windowIndex.size());

        int nextBlock = ceilDiv(start, LEAF_ROWS);
        int endBlockExclusive = (end + 1) / LEAF_ROWS;
        if (nextBlock >= endBlockExclusive) {
            accumulator.addInput(windowIndex, start, end);
            return;
        }

        if (nodes == null) {
            nodes = createNodes(windowIndex.size() / LEAF_ROWS);
            for (CombinableWindowAccumulator[] level : nodes) {
                estimatedSize += sizeOf(level);
            }
        }
        if (start < nextBlock * LEAF_ROWS) {
            accumulator.addInput(windowIndex, start, nextBlock * LEAF_ROWS - 1);
        }
        while (nextBlock < endBlockExclusive) {
            // the largest node that starts at this block and does not extend past the last block
            int level = min(numberOfTrailingZeros(nextBlock), floorLog2(endBlockExclusive - nextBlock));
            accumulator.combine(getOrBuildNode(level, nextBlock >> level));
            nextBlock += 1 << level;
        }
        if (endBlockExclusive * LEAF_ROWS <= end) {
            accumulator.addInput(windowIndex, endBlockExclusive * LEAF_ROWS, end);
        }
    }

    private CombinableWindowAccumulator getOrBuildNode(int level, int index)
    {
        CombinableWindowAccumulator node = nodes[level][index];
        if (node == null) {
            node = buildNode(level, index);
            nodes[level][index] = node;
        }
        return node;
    }

    private CombinableWindowAccumulator buildNode(int level, int index)
    {
        CombinableWindowAccumulator node = (CombinableWindowAccumulator) accumulatorFactory.get();
        if (level == 0) {
            node.addInput(windowIndex, index * LEAF_ROWS, (index + 1) * LEAF_ROWS - 1);
        }
        else {
            node.combine(getOrBuildNode(level - 1, index * 2));
            node.combine(getOrBuildNode(level - 1, index * 2 + 1));
        }
        // count the node before the listener runs, because the listener can read the size
        estimatedSize += node.getEstimatedSize();
        if (level == 0) {
            accumulatedPositionsListener.accept(LEAF_ROWS);
        }
        return node;
    }

    private static CombinableWindowAccumulator[][] createNodes(int leafCount)
    {
        CombinableWindowAccumulator[][] nodes = new CombinableWindowAccumulator[floorLog2(leafCount) + 1][];
        for (int level = 0; level < nodes.length; level++) {
            nodes[level] = new CombinableWindowAccumulator[leafCount >> level];
        }
        return nodes;
    }

    private static int floorLog2(int value)
    {
        return Integer.SIZE - 1 - numberOfLeadingZeros(value);
    }
}
