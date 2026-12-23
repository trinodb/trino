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

import com.google.inject.Inject;
import io.trino.FeaturesConfig;
import io.trino.spi.Page;
import io.trino.spi.PageSortBuffer;
import io.trino.spi.PageSorter;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;

import java.util.Iterator;
import java.util.List;

import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.PagesIndex.TestingFactory.TYPE_OPERATORS;
import static java.util.Objects.requireNonNull;

/**
 * Sorts pages with a {@link FlatSortBuffer}, or with a pages index when the flat sort buffer is disabled or the sort
 * specification has no flat sort codec.
 * <p>
 * A page sorter has no session, so sorted writes follow only the {@code experimental.flat-sort-buffer.enabled} config
 * property, and ignore the {@code flat_sort_buffer_enabled} session property.
 */
public class FlatSortPageSorter
        implements PageSorter
{
    private final PagesIndexPageSorter pagesIndexPageSorter;
    private final FlatSortCodecCompiler flatSortCodecCompiler;
    private final boolean flatSortBufferEnabled;

    @Inject
    public FlatSortPageSorter(PagesIndexPageSorter pagesIndexPageSorter, FlatSortCodecCompiler flatSortCodecCompiler, FeaturesConfig featuresConfig)
    {
        this.pagesIndexPageSorter = requireNonNull(pagesIndexPageSorter, "pagesIndexPageSorter is null");
        this.flatSortCodecCompiler = requireNonNull(flatSortCodecCompiler, "flatSortCodecCompiler is null");
        this.flatSortBufferEnabled = featuresConfig.isFlatSortBufferEnabled();
    }

    public static PageSorter createTestingPageSorter()
    {
        return new FlatSortPageSorter(new PagesIndexPageSorter(new PagesIndex.TestingFactory(false)), new FlatSortCodecCompiler(TYPE_OPERATORS), new FeaturesConfig());
    }

    @Override
    public PageSortBuffer createSortBuffer(List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        if (!flatSortBufferEnabled) {
            return pagesIndexPageSorter.createSortBuffer(types, sortChannels, sortOrders);
        }
        return flatSortCodecCompiler.compile(types, sortChannels, sortOrders)
                .<PageSortBuffer>map(compiledSort -> new FlatPageSortBuffer(new FlatSortBuffer(compiledSort)))
                .orElseGet(() -> pagesIndexPageSorter.createSortBuffer(types, sortChannels, sortOrders));
    }

    @Override
    public Iterator<Page> sort(List<Type> types, List<Page> pages, List<Integer> sortChannels, List<SortOrder> sortOrders, int expectedPositions)
    {
        // the caller holds the pages, so a flat copy of the rows would be memory that nothing reports
        return pagesIndexPageSorter.sort(types, pages, sortChannels, sortOrders, expectedPositions);
    }

    private static final class FlatPageSortBuffer
            implements PageSortBuffer
    {
        private final FlatSortBuffer buffer;

        private FlatPageSortBuffer(FlatSortBuffer buffer)
        {
            this.buffer = requireNonNull(buffer, "buffer is null");
        }

        @Override
        public void addPage(Page page)
        {
            // TODO: bound how far a page can expand. The page is copied whole before the writer checks the size of the
            //  buffer, so a run-length or dictionary-encoded page can take it far past the limit.
            buffer.addPage(page);
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return buffer.retainedSizeInBytes() + buffer.maxSortScratchBytes();
        }

        @Override
        public Iterator<Page> sort()
        {
            // the retained size already includes the sort's working memory
            buffer.sort(newSimpleAggregatedMemoryContext().newLocalMemoryContext(FlatSortPageSorter.class.getSimpleName()));
            return buffer.sortedPages();
        }
    }
}
