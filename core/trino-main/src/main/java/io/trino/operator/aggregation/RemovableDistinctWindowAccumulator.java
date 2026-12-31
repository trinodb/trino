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

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.GroupByHash;
import io.trino.operator.UpdateMemory;
import io.trino.operator.Work;
import io.trino.operator.window.ReusableWindowAccumulator;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.Type;
import it.unimi.dsi.fastutil.ints.IntArrays;

import java.util.List;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static java.util.Objects.requireNonNull;

/**
 * Applies DISTINCT to an aggregate that can remove rows. Tracks how many rows of the frame have each value, so
 * the aggregate sees a value only when its first row enters and its last row leaves.
 */
public class RemovableDistinctWindowAccumulator
        implements ReusableWindowAccumulator
{
    private static final int INSTANCE_SIZE = instanceSize(RemovableDistinctWindowAccumulator.class);
    private static final int EXPECTED_VALUES = 10_000;
    private static final long LARGE_HASH_SIZE = DataSize.of(4, MEGABYTE).toBytes();

    private final WindowAccumulator delegate;
    private final List<Type> argumentTypes;
    private final GroupByHash hash;
    private final PageBuilder pageBuilder;

    // number of rows with each value, indexed by group id
    private int[] rowCounts;
    // number of values with at least one row; the hash also keeps dead values, which have no rows left
    private int liveValueCount;

    public RemovableDistinctWindowAccumulator(
            WindowAccumulator delegate,
            List<Type> argumentTypes,
            FlatHashStrategyCompiler hashStrategyCompiler,
            Session session)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.argumentTypes = ImmutableList.copyOf(argumentTypes);
        this.hash = createGroupByHash(session, this.argumentTypes, false, EXPECTED_VALUES, hashStrategyCompiler, UpdateMemory.NOOP);
        this.pageBuilder = new PageBuilder(this.argumentTypes);
        this.rowCounts = new int[0];
    }

    private RemovableDistinctWindowAccumulator(RemovableDistinctWindowAccumulator other)
    {
        this.delegate = other.delegate.copy();
        this.argumentTypes = other.argumentTypes;
        this.hash = other.hash.copy();
        // rows are never buffered between calls
        this.pageBuilder = new PageBuilder(argumentTypes);
        this.rowCounts = other.rowCounts.clone();
        this.liveValueCount = other.liveValueCount;
    }

    @Override
    public long getEstimatedSize()
    {
        return INSTANCE_SIZE
                + delegate.getEstimatedSize()
                + hash.getEstimatedSize()
                + pageBuilder.getRetainedSizeInBytes()
                + sizeOf(rowCounts);
    }

    @Override
    public WindowAccumulator copy()
    {
        return new RemovableDistinctWindowAccumulator(this);
    }

    @Override
    public boolean hasReusableState()
    {
        return !(delegate instanceof ReusableWindowAccumulator reusable) || reusable.hasReusableState();
    }

    @Override
    public boolean hasExactRemoval()
    {
        return delegate instanceof ReusableWindowAccumulator reusable && reusable.hasExactRemoval();
    }

    @Override
    public void addInput(WindowIndex index, int startPosition, int endPosition)
    {
        int position = startPosition;
        while (position <= endPosition) {
            int[] groupIds = readGroupIds(index, position, endPosition);
            addRows(index, position, groupIds);
            position += groupIds.length;
        }
    }

    @Override
    public boolean removeInput(WindowIndex index, int startPosition, int endPosition)
    {
        // TODO: A duplicate-only removal can leave a non-finite sum unchanged when the surviving
        // values would sum to a finite result. Preserve the order of subsequent exclusions when fixing this.
        // The hash cannot drop a value, so ask for a new accumulator when most of the values are dead. A new
        // accumulator allocates space for the expected values, so fewer than that are not worth dropping, unless
        // the hash is large: wide values that left the frame would otherwise stay until EXPECTED_VALUES of them have.
        int deadValueCount = hash.getGroupCount() - liveValueCount;
        if (deadValueCount > liveValueCount && (deadValueCount > EXPECTED_VALUES || hash.getEstimatedSize() > LARGE_HASH_SIZE)) {
            return false;
        }

        int position = startPosition;
        while (position <= endPosition) {
            int[] groupIds = readGroupIds(index, position, endPosition);
            if (!removeRows(index, position, groupIds)) {
                return false;
            }
            position += groupIds.length;
        }
        return true;
    }

    @Override
    public void output(BlockBuilder blockBuilder)
    {
        delegate.output(blockBuilder);
    }

    private void addRows(WindowIndex index, int startPosition, int[] groupIds)
    {
        rowCounts = IntArrays.grow(rowCounts, hash.getGroupCount());

        // neighboring rows whose values become live are added to the delegate together
        int rangeStart = 0;
        for (int i = 0; i < groupIds.length; i++) {
            int groupId = groupIds[i];
            rowCounts[groupId]++;
            if (rowCounts[groupId] == 1) {
                liveValueCount++;
                continue;
            }
            if (rangeStart < i) {
                delegate.addInput(index, startPosition + rangeStart, startPosition + i - 1);
            }
            rangeStart = i + 1;
        }
        if (rangeStart < groupIds.length) {
            delegate.addInput(index, startPosition + rangeStart, startPosition + groupIds.length - 1);
        }
    }

    private boolean removeRows(WindowIndex index, int startPosition, int[] groupIds)
    {
        // neighboring rows whose values become dead are removed from the delegate together
        int rangeStart = 0;
        for (int i = 0; i < groupIds.length; i++) {
            int groupId = groupIds[i];
            rowCounts[groupId]--;
            if (rowCounts[groupId] == 0) {
                liveValueCount--;
                continue;
            }
            if (rangeStart < i && !delegate.removeInput(index, startPosition + rangeStart, startPosition + i - 1)) {
                return false;
            }
            rangeStart = i + 1;
        }
        return rangeStart == groupIds.length
                || delegate.removeInput(index, startPosition + rangeStart, startPosition + groupIds.length - 1);
    }

    /**
     * Returns the group ids of the rows from startPosition up to endPosition, or up to the row that fills a page.
     */
    private int[] readGroupIds(WindowIndex index, int startPosition, int endPosition)
    {
        Work<int[]> work = hash.getGroupIds(readPage(index, startPosition, endPosition));
        checkState(work.process(), "hash must not wait for memory");
        return work.getResult();
    }

    private Page readPage(WindowIndex index, int startPosition, int endPosition)
    {
        // index is remapped so just go from 0 to argumentTypes.size()
        if (startPosition == endPosition) {
            // A sliding frame mostly adds and removes one row at a time, and a page builder costs more than that row
            Block[] blocks = new Block[argumentTypes.size()];
            for (int channel = 0; channel < blocks.length; channel++) {
                blocks[channel] = index.getSingleValueBlock(channel, startPosition);
            }
            return new Page(1, blocks);
        }

        for (int position = startPosition; position <= endPosition && !pageBuilder.isFull(); position++) {
            for (int channel = 0; channel < argumentTypes.size(); channel++) {
                index.appendTo(channel, position, pageBuilder.getBlockBuilder(channel));
            }
            pageBuilder.declarePosition();
        }
        Page page = pageBuilder.build();
        pageBuilder.reset();
        return page;
    }
}
