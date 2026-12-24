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
package io.trino.operator.project;

import io.trino.spi.block.Block;
import io.trino.spi.block.ValueBlock;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.util.Arrays.copyOfRange;
import static java.util.Objects.checkFromToIndex;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

public class SelectedPositions
{
    private static final long INSTANCE_SIZE = instanceSize(SelectedPositions.class);

    private final boolean isList;
    private final int[] positions;
    private final int offset;
    private final int size;

    public static SelectedPositions positionsList(int[] positions, int offset, int size)
    {
        return new SelectedPositions(true, positions, offset, size);
    }

    public static SelectedPositions positionsRange(int offset, int size)
    {
        return new SelectedPositions(false, new int[0], offset, size);
    }

    private SelectedPositions(boolean isList, int[] positions, int offset, int size)
    {
        this.isList = isList;
        this.positions = requireNonNull(positions, "positions is null");
        this.offset = offset;
        this.size = size;

        checkArgument(offset >= 0, "offset is negative");
        checkArgument(size >= 0, "size is negative");
        if (isList) {
            checkFromToIndex(offset, offset + size, positions.length);
        }
    }

    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + sizeOf(positions);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("isList", isList)
                .add("positions", positions)
                .add("offset", offset)
                .add("size", size)
                .toString();
    }

    public boolean isList()
    {
        return isList;
    }

    public boolean isEmpty()
    {
        return size == 0;
    }

    public boolean isAllPositions(int positionCount)
    {
        return !isList && offset == 0 && size == positionCount;
    }

    public int[] getPositions()
    {
        checkState(isList, "SelectedPositions is a range");
        return positions;
    }

    /**
     * Returns the page position at the specified zero-based index in this selection,
     * which must be less than {@link #size()}.
     */
    public int position(int index)
    {
        checkIndex(index, size);
        return isList ? positions[offset + index] : offset + index;
    }

    public int getOffset()
    {
        return offset;
    }

    public int size()
    {
        return size;
    }

    /**
     * Returns a block containing the selected positions of the specified block, without
     * copying the values of the block.
     */
    public Block select(Block block)
    {
        if (isList) {
            if (block instanceof ValueBlock) {
                // The view retains the positions array, which the caller may reuse for the next page
                return block.getPositions(copyOfRange(positions, offset, offset + size), 0, size);
            }
            return block.getPositions(positions, offset, size);
        }
        if (offset == 0 && size == block.getPositionCount()) {
            return block;
        }
        return block.getRegion(offset, size);
    }

    public SelectedPositions subRange(int start, int end)
    {
        checkFromToIndex(start, end, size);

        int newOffset = this.offset + start;
        int newLength = end - start;
        return new SelectedPositions(isList, positions, newOffset, newLength);
    }
}
