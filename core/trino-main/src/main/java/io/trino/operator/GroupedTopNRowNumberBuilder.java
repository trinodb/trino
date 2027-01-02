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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import io.trino.array.LongBigArray;
import io.trino.operator.RowReferencePageManager.LoadCursor;
import io.trino.operator.RowReferencePageManager.PageDetacher;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.Iterator;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;

/**
 * This class finds the top N rows defined by {@code ordering} for each group specified by {@code groupByHash}.
 */
public class GroupedTopNRowNumberBuilder
        implements GroupedTopNBuilder
{
    private static final long INSTANCE_SIZE = instanceSize(GroupedTopNRowNumberBuilder.class);

    private final List<Type> sourceTypes;
    private final PageWithPositionComparator comparator;
    private final boolean produceRowNumber;
    private final int[] groupByChannels;
    @Nullable
    private GroupByHash groupByHash; // null after output starts
    private final RowReferencePageManager pageManager = new RowReferencePageManager();
    private final GroupedTopNRowNumberAccumulator groupedTopNRowNumberAccumulator;
    private final PageSortKeyPrefixBuffer prefixBuffer;
    private long outputBufferSize;

    public GroupedTopNRowNumberBuilder(
            List<Type> sourceTypes,
            PageOrdering ordering,
            int topN,
            boolean produceRowNumber,
            int[] groupByChannels,
            GroupByHash groupByHash)
    {
        this.sourceTypes = requireNonNull(sourceTypes, "sourceTypes is null");
        requireNonNull(ordering, "ordering is null");
        this.comparator = ordering.getComparator();
        checkArgument(topN > 0, "topN must be > 0");
        this.produceRowNumber = produceRowNumber;
        this.groupByChannels = groupByChannels;
        this.groupByHash = requireNonNull(groupByHash, "groupByHash is null");
        this.prefixBuffer = new PageSortKeyPrefixBuffer(ordering);

        this.groupedTopNRowNumberAccumulator = new GroupedTopNRowNumberAccumulator(
                (leftRowId, rightRowId) -> {
                    Page leftPage = pageManager.getPage(leftRowId);
                    int leftPosition = pageManager.getPosition(leftRowId);
                    Page rightPage = pageManager.getPage(rightRowId);
                    int rightPosition = pageManager.getPosition(rightRowId);
                    return comparator.compareTo(leftPage, leftPosition, rightPage, rightPosition);
                },
                topN,
                pageManager::dereference,
                prefixBuffer.isEnabled(),
                ordering.sortKeyPrefixDecidesTies());
    }

    @Override
    public Work<?> processPage(Page page)
    {
        return processPage(page, null);
    }

    /**
     * Process a page that the caller reuses once the work completes. Rows that remain in the heap are copied through
     * the detacher before then, and a page without any is never copied.
     */
    public Work<?> processBorrowedPage(Page page, PageDetacher detacher)
    {
        // A group by hash can remember a dictionary across pages
        checkState(groupByChannels.length == 0, "Grouped pages cannot be borrowed");
        return processPage(page, requireNonNull(detacher, "detacher is null"));
    }

    private Work<?> processPage(Page page, @Nullable PageDetacher detacher)
    {
        if (groupByHash == null) {
            throw new IllegalStateException("already producing output");
        }
        return new TransformWork<>(
                groupByHash.getGroupIds(page.getColumns(groupByChannels)),
                groupIds -> {
                    processPage(page, groupByHash.getGroupCount(), groupIds, detacher);
                    return null;
                });
    }

    /**
     * Find the value of a channel in the last of the top N rows when there is a single group.
     *
     * @return a view of the one position, or null if there are fewer than N rows
     */
    @Nullable
    public Block findLastValueIfFull(int channel)
    {
        checkState(groupByChannels.length == 0, "Rows are grouped");
        long rowId = groupedTopNRowNumberAccumulator.findLastRowIdIfFull(0);
        if (rowId == -1) {
            return null;
        }
        return pageManager.getPage(rowId).getBlock(channel).getRegion(pageManager.getPosition(rowId), 1);
    }

    @Override
    public Iterator<Page> buildResult()
    {
        if (groupByHash == null) {
            throw new IllegalStateException("already producing output");
        }
        int groupIdCount = groupByHash.getGroupCount();
        groupByHash = null;
        return new ResultIterator(groupIdCount);
    }

    @Override
    public long getEstimatedSizeInBytes()
    {
        return INSTANCE_SIZE
                + (groupByHash == null ? 0L : groupByHash.getEstimatedSize())
                + pageManager.sizeOf()
                + prefixBuffer.sizeOf()
                + outputBufferSize
                + groupedTopNRowNumberAccumulator.sizeOf();
    }

    private void processPage(Page newPage, int groupCount, int[] groupIds, @Nullable PageDetacher detacher)
    {
        long[] prefixes = prefixBuffer.fill(newPage, groupedTopNRowNumberAccumulator::disableSortKeyPrefixes);

        int firstPositionToAdd = groupedTopNRowNumberAccumulator.findFirstPositionToAdd(newPage, groupCount, groupIds, comparator, pageManager, prefixes);
        if (firstPositionToAdd < 0) {
            return;
        }

        try (LoadCursor loadCursor = detacher == null ? pageManager.add(newPage, firstPositionToAdd) : pageManager.addBorrowed(newPage, firstPositionToAdd, detacher)) {
            for (int position = firstPositionToAdd; position < newPage.getPositionCount(); position++) {
                int groupId = groupIds[position];
                loadCursor.advance();
                groupedTopNRowNumberAccumulator.add(groupId, loadCursor, prefixes == null ? 0 : prefixes[position]);
            }
            verify(!loadCursor.advance());
        }

        pageManager.compactIfNeeded();
    }

    @Nullable
    @VisibleForTesting
    GroupByHash getGroupByHash()
    {
        return groupByHash;
    }

    private class ResultIterator
            extends AbstractIterator<Page>
    {
        private final PageBuilder pageBuilder;
        private final int groupIdCount;
        private int currentGroupId = -1;
        private final LongBigArray rowIdOutput = new LongBigArray();
        private long currentGroupSize;
        private int currentIndexInGroup;

        private ResultIterator(int groupIdCount)
        {
            this.groupIdCount = groupIdCount;
            ImmutableList.Builder<Type> sourceTypesBuilders = ImmutableList.<Type>builder().addAll(sourceTypes);
            if (produceRowNumber) {
                sourceTypesBuilders.add(BIGINT);
            }
            pageBuilder = new PageBuilder(sourceTypesBuilders.build());
            outputBufferSize = bufferSize();
        }

        private long bufferSize()
        {
            return pageBuilder.getRetainedSizeInBytes() + rowIdOutput.sizeOf();
        }

        @Override
        protected Page computeNext()
        {
            while (!pageBuilder.isFull()) {
                while (currentIndexInGroup >= currentGroupSize) {
                    if (currentGroupId + 1 >= groupIdCount) {
                        return buildPage();
                    }
                    currentGroupId++;
                    currentGroupSize = groupedTopNRowNumberAccumulator.drainTo(currentGroupId, rowIdOutput);
                    currentIndexInGroup = 0;
                }

                long rowId = rowIdOutput.get(currentIndexInGroup);
                Page page = pageManager.getPage(rowId);
                int position = pageManager.getPosition(rowId);
                for (int i = 0; i < sourceTypes.size(); i++) {
                    Block block = page.getBlock(i);
                    pageBuilder.getBlockBuilder(i).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
                }
                if (produceRowNumber) {
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(sourceTypes.size()), currentIndexInGroup + 1);
                }
                pageBuilder.declarePosition();
                currentIndexInGroup++;

                // Deference the row for hygiene, but no need to compact them at this point
                pageManager.dereference(rowId);
            }

            return buildPage();
        }

        private Page buildPage()
        {
            if (pageBuilder.isEmpty()) {
                outputBufferSize = 0;
                return endOfData();
            }
            Page page = pageBuilder.build();
            // Reset before measuring so the estimate does not count the page the caller now owns
            pageBuilder.reset();
            outputBufferSize = bufferSize();
            return page;
        }
    }
}
