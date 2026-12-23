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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import io.airlift.units.DataSize;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.FlatSortBuffer;
import io.trino.operator.FlatSortCodecCompiler;
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndex.Factory;
import io.trino.operator.PagesIndexOrdering;
import io.trino.operator.UpdateMemory;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Suppliers.memoize;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterators.transform;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.lang.Math.max;
import static java.util.Collections.emptyIterator;
import static java.util.Objects.requireNonNull;

public class OrderedAccumulatorFactory
        implements AccumulatorFactory
{
    private static final DataSize MAX_BATCH_SIZE = DataSize.of(16, MEGABYTE);
    // the rows of a grouped flat sort lead with their group id
    private static final int GROUP_ID_CHANNEL = 0;

    private final AccumulatorFactory delegate;
    private final List<Type> sourceTypes;
    private final List<Integer> argumentChannels;
    private final List<Integer> orderByChannels;
    private final List<SortOrder> orderings;

    private final Factory pagesIndexFactory;
    private final long maxBatchSizeInBytes;

    // empty when the rows are sorted with a pages index; compiled when the first accumulator is created
    private final Supplier<Optional<CompiledSort>> flatSort;
    private final Supplier<Optional<CompiledSort>> groupedFlatSort;

    public OrderedAccumulatorFactory(
            AccumulatorFactory delegate,
            List<Type> sourceTypes,
            List<Integer> argumentChannels,
            List<Integer> orderByChannels,
            List<SortOrder> orderings,
            Factory pagesIndexFactory,
            boolean flatSortBufferEnabled,
            FlatSortCodecCompiler flatSortCodecCompiler)
    {
        this(delegate,
                sourceTypes,
                argumentChannels,
                orderByChannels,
                orderings,
                pagesIndexFactory,
                flatSortBufferEnabled,
                flatSortCodecCompiler,
                MAX_BATCH_SIZE);
    }

    @VisibleForTesting
    public OrderedAccumulatorFactory(
            AccumulatorFactory delegate,
            List<Type> sourceTypes,
            List<Integer> argumentChannels,
            List<Integer> orderByChannels,
            List<SortOrder> orderings,
            Factory pagesIndexFactory,
            boolean flatSortBufferEnabled,
            FlatSortCodecCompiler flatSortCodecCompiler,
            DataSize maxBatchSize)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.sourceTypes = ImmutableList.copyOf(requireNonNull(sourceTypes, "sourceTypes is null"));
        this.argumentChannels = ImmutableList.copyOf(requireNonNull(argumentChannels, "argumentChannels is null"));
        this.orderByChannels = ImmutableList.copyOf(requireNonNull(orderByChannels, "orderByChannels is null"));
        this.orderings = ImmutableList.copyOf(requireNonNull(orderings, "orderings is null"));
        checkArgument(!orderByChannels.isEmpty(), "Order by channels is empty");
        checkArgument(orderByChannels.size() == orderings.size(), "orderByChannels and orderings differ in size: %s and %s", orderByChannels.size(), orderings.size());
        this.pagesIndexFactory = requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
        this.maxBatchSizeInBytes = maxBatchSize.toBytes();
        requireNonNull(flatSortCodecCompiler, "flatSortCodecCompiler is null");
        if (flatSortBufferEnabled) {
            this.flatSort = memoize(() -> flatSortCodecCompiler.compile(this.sourceTypes, this.orderByChannels, this.orderings));
            this.groupedFlatSort = memoize(() -> compileGroupedFlatSort(flatSortCodecCompiler));
        }
        else {
            this.flatSort = Optional::empty;
            this.groupedFlatSort = Optional::empty;
        }
    }

    /**
     * The flat sort of rows with a leading group id channel, by group id and then by the order-by channels.
     */
    private Optional<CompiledSort> compileGroupedFlatSort(FlatSortCodecCompiler flatSortCodecCompiler)
    {
        return flatSortCodecCompiler.compile(
                ImmutableList.<Type>builder()
                        .add(INTEGER)
                        .addAll(sourceTypes)
                        .build(),
                ImmutableList.<Integer>builder()
                        .add(GROUP_ID_CHANNEL)
                        .addAll(orderByChannels.stream()
                                .map(channel -> channel + 1)
                                .collect(toImmutableList()))
                        .build(),
                ImmutableList.<SortOrder>builder()
                        .add(ASC_NULLS_LAST)
                        .addAll(orderings)
                        .build());
    }

    @Override
    public List<Class<?>> getLambdaInterfaces()
    {
        return delegate.getLambdaInterfaces();
    }

    @Override
    public Accumulator createAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        Accumulator accumulator = delegate.createAccumulator(lambdaProviders);
        return new OrderedAccumulator(accumulator, createBufferedRows(), argumentChannels);
    }

    private BufferedRows createBufferedRows()
    {
        return flatSort.get()
                .<BufferedRows>map(FlatBufferedRows::new)
                .orElseGet(() -> new PagesIndexBufferedRows(pagesIndexFactory, sourceTypes, orderByChannels, orderings));
    }

    @Override
    public Accumulator createIntermediateAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        return delegate.createIntermediateAccumulator(lambdaProviders);
    }

    @Override
    public GroupedAccumulator createGroupedAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        return new OrderingGroupedAccumulator(
                () -> delegate.createGroupedAccumulator(lambdaProviders),
                createGroupedBufferedRows(),
                argumentChannels,
                maxBatchSizeInBytes);
    }

    private GroupedBufferedRows createGroupedBufferedRows()
    {
        return groupedFlatSort.get()
                .<GroupedBufferedRows>map(FlatGroupedBufferedRows::new)
                .orElseGet(() -> new PagesIndexGroupedBufferedRows(pagesIndexFactory, sourceTypes, orderByChannels, orderings));
    }

    @Override
    public GroupedAccumulator createGroupedIntermediateAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        return delegate.createGroupedIntermediateAccumulator(lambdaProviders);
    }

    @Override
    public AggregationMaskBuilder createAggregationMaskBuilder()
    {
        return delegate.createAggregationMaskBuilder();
    }

    /**
     * Whether both the grouped and the non-grouped accumulators sort with a {@link FlatSortBuffer}.
     */
    @VisibleForTesting
    boolean usesFlatSortBuffer()
    {
        return flatSort.get().isPresent() && groupedFlatSort.get().isPresent();
    }

    /**
     * The rows an accumulator buffers until its input ends, which are then sorted once and read once.
     */
    private interface BufferedRows
    {
        void addPage(Page page);

        /**
         * The size of the rows, without the working memory of the sort.
         */
        long getEstimatedSize();

        /**
         * An upper bound on the working memory of {@link #sort()}, which the owner reports before it sorts.
         */
        long maxSortScratchBytes();

        void sort();

        /**
         * The rows in sort order.
         */
        Iterator<Page> sortedPages();
    }

    private static class FlatBufferedRows
            implements BufferedRows
    {
        private final FlatSortBuffer buffer;

        private FlatBufferedRows(CompiledSort compiledSort)
        {
            this.buffer = new FlatSortBuffer(compiledSort);
        }

        @Override
        public void addPage(Page page)
        {
            // TODO: buffer constant and dictionary-encoded arguments without copying them into every row, because ordered
            //  aggregation cannot spill the larger rows
            buffer.addPage(page);
        }

        @Override
        public long getEstimatedSize()
        {
            return buffer.retainedSizeInBytes();
        }

        @Override
        public long maxSortScratchBytes()
        {
            return buffer.maxSortScratchBytes();
        }

        @Override
        public void sort()
        {
            // the accumulator already reports the sort's working memory, so the sort charges it to a context of its own
            buffer.sort(newSimpleAggregatedMemoryContext().newLocalMemoryContext(OrderedAccumulatorFactory.class.getSimpleName()));
        }

        @Override
        public Iterator<Page> sortedPages()
        {
            // TODO: output only the argument channels, so columns that are only sorted by are not materialized
            return buffer.sortedPages();
        }
    }

    private static class PagesIndexBufferedRows
            implements BufferedRows
    {
        private final PagesIndex pagesIndex;
        private final PagesIndexOrdering pagesIndexOrdering;

        private PagesIndexBufferedRows(Factory pagesIndexFactory, List<Type> types, List<Integer> orderByChannels, List<SortOrder> orderings)
        {
            this.pagesIndex = pagesIndexFactory.newPagesIndex(types, 10_000);
            this.pagesIndexOrdering = pagesIndex.createPagesIndexComparator(orderByChannels, orderings);
        }

        @Override
        public void addPage(Page page)
        {
            pagesIndex.addPage(page);
        }

        @Override
        public long getEstimatedSize()
        {
            return pagesIndex.getEstimatedSize().toBytes();
        }

        @Override
        public long maxSortScratchBytes()
        {
            return 0;
        }

        @Override
        public void sort()
        {
            pagesIndex.sort(pagesIndexOrdering);
        }

        @Override
        public Iterator<Page> sortedPages()
        {
            return pagesIndex.getSortedPages();
        }
    }

    /**
     * The rows of a grouped accumulator, buffered with their group ids until its input ends, then sorted once and read once.
     */
    private interface GroupedBufferedRows
    {
        /**
         * Adds the rows of the page. The {@code groupIds} are not retained, and may be longer than the page.
         */
        void addPage(int[] groupIds, Page page);

        /**
         * The size of the rows, without the working memory of the sort.
         */
        long getEstimatedSize();

        /**
         * An upper bound on the memory {@link #sort} adds, which the owner reports before it sorts.
         */
        long maxSortScratchBytes(int groupCount);

        /**
         * Sorts the rows, whose group ids are below {@code groupCount}, by group id and then by the order-by channels.
         */
        void sort(int groupCount);

        /**
         * The rows in sort order.
         */
        Iterator<GroupedPage> sortedPages();
    }

    /**
     * Sorted rows and the group id of each. The reader owns {@code groupIds} and may change them.
     */
    private record GroupedPage(int[] groupIds, Page page)
    {
        public int positionCount()
        {
            return groupIds.length;
        }

        public int lastGroupId()
        {
            return groupIds[groupIds.length - 1];
        }

        public GroupedPage getRegion(int start, int length)
        {
            return new GroupedPage(Arrays.copyOfRange(groupIds, start, start + length), page.getRegion(start, length));
        }

        public long getRetainedSizeInBytes()
        {
            return sizeOf(groupIds) + page.getRetainedSizeInBytes();
        }
    }

    // Sorts rows that lead with their group id
    private static class FlatGroupedBufferedRows
            implements GroupedBufferedRows
    {
        private final FlatBufferedRows rows;

        private FlatGroupedBufferedRows(CompiledSort compiledSort)
        {
            this.rows = new FlatBufferedRows(compiledSort);
        }

        @Override
        public void addPage(int[] groupIds, Page page)
        {
            // the flat sort buffer copies the rows, so the block does not outlive this call
            rows.addPage(page.prependColumn(new IntArrayBlock(page.getPositionCount(), Optional.empty(), groupIds)));
        }

        @Override
        public long getEstimatedSize()
        {
            return rows.getEstimatedSize();
        }

        @Override
        public long maxSortScratchBytes(int groupCount)
        {
            return rows.maxSortScratchBytes();
        }

        @Override
        public void sort(int groupCount)
        {
            rows.sort();
        }

        @Override
        public Iterator<GroupedPage> sortedPages()
        {
            return transform(rows.sortedPages(), FlatGroupedBufferedRows::splitGroupIds);
        }

        private static GroupedPage splitGroupIds(Page page)
        {
            IntArrayBlock block = (IntArrayBlock) page.getBlock(GROUP_ID_CHANNEL);
            int start = block.getRawValuesOffset();
            return new GroupedPage(
                    Arrays.copyOfRange(block.getRawValues(), start, start + page.getPositionCount()),
                    page.getColumns(IntStream.range(1, page.getChannelCount()).toArray()));
        }
    }

    // Moves the rows of each group together by counting the rows per group, then sorts each group by the order-by channels
    private static class PagesIndexGroupedBufferedRows
            implements GroupedBufferedRows
    {
        private final PagesIndex pagesIndex;
        private final PagesIndexOrdering pagesIndexOrdering;
        @Nullable
        private IntArrayList rowGroupIds = new IntArrayList(); // group id of each row in pagesIndex, null after sort()
        @Nullable
        private int[] groupStarts; // position of the first sorted row of each group, set by sort()
        // position and group id of the next sorted row to read
        private int readPosition;
        private int readGroupId;

        private PagesIndexGroupedBufferedRows(Factory pagesIndexFactory, List<Type> types, List<Integer> orderByChannels, List<SortOrder> orderings)
        {
            this.pagesIndex = pagesIndexFactory.newPagesIndex(types, 10_000);
            this.pagesIndexOrdering = pagesIndex.createPagesIndexComparator(orderByChannels, orderings);
        }

        @Override
        public void addPage(int[] groupIds, Page page)
        {
            rowGroupIds.addElements(rowGroupIds.size(), groupIds, 0, page.getPositionCount());
            pagesIndex.addPage(page);
        }

        @Override
        public long getEstimatedSize()
        {
            long estimatedSize = pagesIndex.getEstimatedSize().toBytes();
            if (rowGroupIds != null) {
                estimatedSize += sizeOf(rowGroupIds.elements());
            }
            if (groupStarts != null) {
                estimatedSize += sizeOf(groupStarts);
            }
            return estimatedSize;
        }

        @Override
        public long maxSortScratchBytes(int groupCount)
        {
            // the start and the next position of each group
            return sizeOfIntArray(groupCount + 1) + sizeOfIntArray(groupCount);
        }

        @Override
        public void sort(int groupCount)
        {
            int positionCount = pagesIndex.getPositionCount();
            int[] groupIds = rowGroupIds.elements();
            groupStarts = new int[groupCount + 1];
            for (int position = 0; position < positionCount; position++) {
                groupStarts[groupIds[position] + 1]++;
            }
            for (int groupId = 0; groupId < groupCount; groupId++) {
                groupStarts[groupId + 1] += groupStarts[groupId];
            }
            // move each row into the position range of its group in place
            int[] nextPositions = Arrays.copyOf(groupStarts, groupCount);
            for (int groupId = 0; groupId < groupCount; groupId++) {
                int groupEnd = groupStarts[groupId + 1];
                int position = nextPositions[groupId];
                while (position < groupEnd) {
                    int rowGroupId = groupIds[position];
                    if (rowGroupId == groupId) {
                        position++;
                    }
                    else {
                        int target = nextPositions[rowGroupId]++;
                        pagesIndex.swap(position, target);
                        groupIds[position] = groupIds[target];
                        groupIds[target] = rowGroupId;
                    }
                }
            }
            rowGroupIds = null;
            for (int groupId = 0; groupId < groupCount; groupId++) {
                if (groupStarts[groupId + 1] - groupStarts[groupId] > 1) {
                    pagesIndex.sort(pagesIndexOrdering, groupStarts[groupId], groupStarts[groupId + 1]);
                }
            }
        }

        @Override
        public Iterator<GroupedPage> sortedPages()
        {
            return transform(pagesIndex.getSortedPages(), this::attachGroupIds);
        }

        // the pages are read once and in order
        private GroupedPage attachGroupIds(Page page)
        {
            int[] groupIds = new int[page.getPositionCount()];
            for (int index = 0; index < groupIds.length; index++) {
                while (groupStarts[readGroupId + 1] <= readPosition) {
                    readGroupId++;
                }
                groupIds[index] = readGroupId;
                readPosition++;
            }
            return new GroupedPage(groupIds, page);
        }
    }

    private static class OrderedAccumulator
            implements Accumulator
    {
        private final Accumulator accumulator;
        private final int[] argumentChannels;
        @Nullable
        private BufferedRows bufferedRows; // null after all sorted rows are replayed
        private long sortScratchBytes; // working memory of the sort, set by prepareFinal() until the rows are sorted
        @Nullable
        private Iterator<Page> sortedPages; // set while prepareFinal() replays bufferedRows

        private OrderedAccumulator(Accumulator accumulator, BufferedRows bufferedRows, List<Integer> argumentChannels)
        {
            this.accumulator = requireNonNull(accumulator, "accumulator is null");
            this.bufferedRows = requireNonNull(bufferedRows, "bufferedRows is null");
            this.argumentChannels = Ints.toArray(argumentChannels);
        }

        @Override
        public long getEstimatedSize()
        {
            long estimatedSize = accumulator.getEstimatedSize() + sortScratchBytes;
            if (bufferedRows != null) {
                estimatedSize += bufferedRows.getEstimatedSize();
            }
            return estimatedSize;
        }

        @Override
        public Accumulator copy()
        {
            throw new UnsupportedOperationException("Ordered aggregation function state can not be copied");
        }

        @Override
        public void addInput(Page page, AggregationMask mask)
        {
            checkState(bufferedRows != null && sortScratchBytes == 0 && sortedPages == null, "prepareFinal() already called");
            bufferedRows.addPage(mask.filterPage(page));
        }

        @Override
        public void addIntermediate(Block block)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void evaluateIntermediate(BlockBuilder blockBuilder)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void evaluateFinal(BlockBuilder blockBuilder)
        {
            checkState(bufferedRows == null, "prepareFinal() not completed");
            accumulator.evaluateFinal(blockBuilder);
        }

        @Override
        public boolean prepareFinal(UpdateMemory updateMemory)
        {
            if (bufferedRows != null) {
                if (sortedPages == null) {
                    // the working memory is already reported when resuming after a yield
                    if (sortScratchBytes == 0) {
                        sortScratchBytes = bufferedRows.maxSortScratchBytes();
                        if (sortScratchBytes > 0 && !updateMemory.update()) {
                            // resume by sorting on the next call
                            return false;
                        }
                    }
                    bufferedRows.sort();
                    sortScratchBytes = 0;
                    sortedPages = bufferedRows.sortedPages();
                }
                AggregationMask mask = AggregationMask.createSelectAll(0);
                while (sortedPages.hasNext()) {
                    Page arguments = sortedPages.next();
                    mask.reset(arguments.getPositionCount());
                    accumulator.addInput(arguments.getColumns(argumentChannels), mask);
                    // the last page is reported after bufferedRows is released
                    if (sortedPages.hasNext() && !updateMemory.update()) {
                        // resume from the next sorted page on the next call
                        return false;
                    }
                }
                // release bufferedRows memory after transferring its contents into the accumulator
                bufferedRows = null;
                sortedPages = null;
                if (!updateMemory.update()) {
                    return false;
                }
            }
            return accumulator.prepareFinal(updateMemory);
        }
    }

    // Replays the sorted rows into a fresh delegate for each batch of consecutive groups, so the state of only one batch is live
    private static class OrderingGroupedAccumulator
            implements GroupedAccumulator
    {
        private final Supplier<GroupedAccumulator> accumulatorFactory;
        private final int[] argumentChannels;
        private final long maxBatchSizeInBytes;
        @Nullable
        private GroupedBufferedRows bufferedRows; // null after all sorted rows are replayed
        private long sortScratchBytes; // working memory of the sort, set while prepareFinal() sorts
        private Iterator<GroupedPage> sortedPages = emptyIterator(); // set by prepareFinal(), empty again after all sorted rows are replayed
        @Nullable
        private GroupedPage nextBatchPage; // sorted rows read past the end of the current batch
        @Nullable
        private UpdateMemory updateMemory; // set by prepareFinal()
        @Nullable
        private GroupedAccumulator batch; // state of the groups in [batchStartGroupId, batchEndGroupId)
        private int batchStartGroupId;
        private int batchEndGroupId;
        private int groupCount;

        private OrderingGroupedAccumulator(
                Supplier<GroupedAccumulator> accumulatorFactory,
                GroupedBufferedRows bufferedRows,
                List<Integer> argumentChannels,
                long maxBatchSizeInBytes)
        {
            this.accumulatorFactory = requireNonNull(accumulatorFactory, "accumulatorFactory is null");
            this.bufferedRows = requireNonNull(bufferedRows, "bufferedRows is null");
            this.argumentChannels = Ints.toArray(argumentChannels);
            this.maxBatchSizeInBytes = maxBatchSizeInBytes;
        }

        @Override
        public long getEstimatedSize()
        {
            long estimatedSize = sortScratchBytes;
            if (bufferedRows != null) {
                estimatedSize += bufferedRows.getEstimatedSize();
            }
            if (nextBatchPage != null) {
                estimatedSize += nextBatchPage.getRetainedSizeInBytes();
            }
            if (batch != null) {
                estimatedSize += batch.getEstimatedSize();
            }
            return estimatedSize;
        }

        @Override
        public void compactIfNecessary(LocalMemoryContext memoryContext)
        {
            // Input rows are buffered and replayed in batches during evaluateFinal.
        }

        @Override
        public void setGroupCount(int groupCount)
        {
            this.groupCount = max(this.groupCount, groupCount);
        }

        @Override
        public void addInput(int[] groupIds, Page page, AggregationMask mask)
        {
            checkState(updateMemory == null, "prepareFinal() already called");
            if (mask.isSelectNone()) {
                return;
            }
            int[] rowGroupIds = groupIds;
            if (!mask.isSelectAll()) {
                rowGroupIds = new int[mask.getSelectedPositionCount()];
                int[] selectedPositions = mask.getSelectedPositions();
                for (int index = 0; index < rowGroupIds.length; index++) {
                    rowGroupIds[index] = groupIds[selectedPositions[index]];
                }
            }
            bufferedRows.addPage(rowGroupIds, mask.filterPage(page));
        }

        @Override
        public void addIntermediate(int[] groupIds, Block block)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void evaluateIntermediate(int groupId, BlockBuilder output)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void evaluateFinal(int groupId, BlockBuilder output)
        {
            checkState(updateMemory != null, "prepareFinal() not called");
            checkArgument(groupId < groupCount, "groupId %s is not below group count %s", groupId, groupCount);
            checkArgument(groupId >= batchStartGroupId, "groupId %s precedes the current batch starting at %s", groupId, batchStartGroupId);
            while (groupId >= batchEndGroupId) {
                buildNextBatch();
            }
            batch.evaluateFinal(groupId - batchStartGroupId, output);
        }

        @Override
        public void prepareFinal(UpdateMemory updateMemory)
        {
            checkState(this.updateMemory == null, "prepareFinal() already called");
            this.updateMemory = requireNonNull(updateMemory, "updateMemory is null");
            sortScratchBytes = bufferedRows.maxSortScratchBytes(groupCount);
            if (sortScratchBytes > 0) {
                // result ignored, prepareFinal cannot yield
                updateMemory.update();
            }
            bufferedRows.sort(groupCount);
            sortScratchBytes = 0;
            sortedPages = bufferedRows.sortedPages();
        }

        private void buildNextBatch()
        {
            batchStartGroupId = batchEndGroupId;
            batchEndGroupId = groupCount;
            batch = accumulatorFactory.get();
            boolean full = false;
            AggregationMask mask = AggregationMask.createSelectAll(0);
            while (nextBatchPage != null || sortedPages.hasNext()) {
                GroupedPage page = nextBatchPage;
                nextBatchPage = null;
                if (page == null) {
                    page = sortedPages.next();
                }
                if (full && page.lastGroupId() >= batchEndGroupId) {
                    int batchPositions = countBatchPositions(page.groupIds());
                    nextBatchPage = page.getRegion(batchPositions, page.positionCount() - batchPositions);
                    page = page.getRegion(0, batchPositions);
                }
                if (page.positionCount() > 0) {
                    int lastGroupId = page.lastGroupId();
                    checkState(lastGroupId < groupCount, "last groupId %s is not below group count %s", lastGroupId, groupCount);
                    addToBatch(page, lastGroupId, mask);
                    if (!full && batch.getEstimatedSize() >= maxBatchSizeInBytes) {
                        // the batch ends after the last group added, whose rows may continue after this page
                        full = true;
                        batchEndGroupId = lastGroupId + 1;
                    }
                }
                if (full) {
                    // result ignored, evaluateFinal cannot yield
                    updateMemory.update();
                }
                if (nextBatchPage != null) {
                    break;
                }
            }
            if (nextBatchPage == null) {
                // release the memory of the rows after replaying all of them; any remaining groups are empty
                bufferedRows = null;
                sortedPages = emptyIterator();
            }
            batch.setGroupCount(batchEndGroupId - batchStartGroupId);
            batch.prepareFinal(updateMemory);
        }

        /**
         * The number of leading rows of a sorted page that belong to groups before {@code batchEndGroupId}, which the last row does not.
         */
        private int countBatchPositions(int[] groupIds)
        {
            int count = 0;
            while (groupIds[count] < batchEndGroupId) {
                count++;
            }
            return count;
        }

        private void addToBatch(GroupedPage page, int lastGroupId, AggregationMask mask)
        {
            // make the group ids relative to the batch
            int[] groupIds = page.groupIds();
            for (int position = 0; position < groupIds.length; position++) {
                groupIds[position] -= batchStartGroupId;
            }
            batch.setGroupCount(lastGroupId - batchStartGroupId + 1);
            mask.reset(groupIds.length);
            batch.addInput(groupIds, page.page().getColumns(argumentChannels), mask);
        }
    }
}
