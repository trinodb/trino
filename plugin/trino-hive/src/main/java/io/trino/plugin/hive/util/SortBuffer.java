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
package io.trino.plugin.hive.util;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.PageSortBuffer;
import io.trino.spi.PageSorter;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

public class SortBuffer
{
    private static final int INSTANCE_SIZE = instanceSize(SortBuffer.class);

    private final long maxMemoryBytes;
    private final List<Type> types;
    private final List<Integer> sortFields;
    private final List<SortOrder> sortOrders;
    private final PageSorter pageSorter;

    // null when the buffer has no rows
    @Nullable
    private PageSortBuffer pageSortBuffer;
    private int rowCount;

    public SortBuffer(
            DataSize maxMemory,
            List<Type> types,
            List<Integer> sortFields,
            List<SortOrder> sortOrders,
            PageSorter pageSorter)
    {
        checkArgument(maxMemory.toBytes() > 0, "maxMemory is zero");
        this.maxMemoryBytes = maxMemory.toBytes();
        this.types = requireNonNull(types, "types is null");
        this.sortFields = ImmutableList.copyOf(requireNonNull(sortFields, "sortFields is null"));
        this.sortOrders = ImmutableList.copyOf(requireNonNull(sortOrders, "sortOrders is null"));
        this.pageSorter = requireNonNull(pageSorter, "pageSorter is null");
    }

    public long getRetainedBytes()
    {
        return INSTANCE_SIZE + usedMemoryBytes();
    }

    public boolean isEmpty()
    {
        return pageSortBuffer == null;
    }

    public boolean isFull()
    {
        return usedMemoryBytes() >= maxMemoryBytes;
    }

    public boolean canAdd(Page page)
    {
        return !isFull() &&
                ((((long) rowCount) + page.getPositionCount()) <= Integer.MAX_VALUE);
    }

    public void add(Page page)
    {
        checkState(canAdd(page), "page buffer is full");
        if (page.getPositionCount() == 0) {
            return;
        }
        if (pageSortBuffer == null) {
            pageSortBuffer = pageSorter.createSortBuffer(types, sortFields, sortOrders);
        }
        pageSortBuffer.addPage(page);
        rowCount = addExact(rowCount, page.getPositionCount());
    }

    public static void appendPositionTo(Page page, int position, PageBuilder pageBuilder)
    {
        pageBuilder.declarePosition();
        for (int i = 0; i < page.getChannelCount(); i++) {
            Block block = page.getBlock(i);
            BlockBuilder blockBuilder = pageBuilder.getBlockBuilder(i);
            blockBuilder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
        }
    }

    public void flushTo(Consumer<Page> consumer)
    {
        checkState(!isEmpty(), "page buffer is empty");

        // if this fails, the sorted buffer is kept, and accepts no more rows, until the writer is rolled back
        pageSortBuffer.sort().forEachRemaining(consumer);

        clear();
    }

    public void clear()
    {
        pageSortBuffer = null;
        rowCount = 0;
    }

    private long usedMemoryBytes()
    {
        if (pageSortBuffer == null) {
            return 0;
        }
        return pageSortBuffer.getRetainedSizeInBytes();
    }
}
