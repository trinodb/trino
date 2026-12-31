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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.trino.spi.Page;
import io.trino.spi.PageSortBuffer;
import io.trino.spi.PageSorter;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

public class PagesIndexPageSorter
        implements PageSorter
{
    private final PagesIndex.Factory pagesIndexFactory;

    @Inject
    public PagesIndexPageSorter(PagesIndex.Factory pagesIndexFactory)
    {
        this.pagesIndexFactory = requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
    }

    @Override
    public PageSortBuffer createSortBuffer(List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        return new PagesIndexSortBuffer(types, sortChannels, sortOrders);
    }

    @Override
    public Iterator<Page> sort(List<Type> types, List<Page> pages, List<Integer> sortChannels, List<SortOrder> sortOrders, int expectedPositions)
    {
        PagesIndex pagesIndex = pagesIndexFactory.newPagesIndex(types, expectedPositions);
        pages.forEach(pagesIndex::addPage);
        pagesIndex.sort(sortChannels, sortOrders, newSimpleAggregatedMemoryContext().newLocalMemoryContext(PagesIndexPageSorter.class.getSimpleName()));

        return pagesIndex.getSortedPages();
    }

    /**
     * Keeps the pages and builds the pages index only to sort them. The retained size is that of the pages; the index
     * built by the sort, a row address and possibly a key prefix per row, is not included.
     */
    private final class PagesIndexSortBuffer
            implements PageSortBuffer
    {
        private final List<Type> types;
        private final List<Integer> sortChannels;
        private final List<SortOrder> sortOrders;
        private final List<Page> pages = new ArrayList<>();
        private long retainedSizeInBytes;
        private int positionCount;
        private boolean sorted;

        private PagesIndexSortBuffer(List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders)
        {
            this.types = ImmutableList.copyOf(requireNonNull(types, "types is null"));
            this.sortChannels = ImmutableList.copyOf(requireNonNull(sortChannels, "sortChannels is null"));
            this.sortOrders = ImmutableList.copyOf(requireNonNull(sortOrders, "sortOrders is null"));
        }

        @Override
        public void addPage(Page page)
        {
            checkState(!sorted, "buffer is already sorted");
            positionCount = addExact(positionCount, page.getPositionCount());
            pages.add(page);
            retainedSizeInBytes += page.getRetainedSizeInBytes();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return retainedSizeInBytes;
        }

        @Override
        public Iterator<Page> sort()
        {
            checkState(!sorted, "buffer is already sorted");
            sorted = true;
            return PagesIndexPageSorter.this.sort(types, pages, sortChannels, sortOrders, positionCount);
        }
    }
}
