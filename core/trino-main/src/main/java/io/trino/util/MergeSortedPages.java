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
package io.trino.util;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DriverYieldSignal;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.OptionalLong;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

public final class MergeSortedPages
{
    private static final PageBreakPredicate WHEN_FULL = (pageBuilder, _, _) -> pageBuilder.isFull();

    private MergeSortedPages() {}

    public static WorkProcessor<Page> mergeSortedPages(
            List<WorkProcessor<Page>> pageProducers,
            PageWithPositionComparator comparator,
            List<Type> outputTypes,
            OptionalLong limit,
            AggregatedMemoryContext aggregatedMemoryContext,
            DriverYieldSignal yieldSignal)
    {
        return mergeSortedPages(
                pageProducers,
                comparator,
                IntStream.range(0, outputTypes.size()).boxed().collect(toImmutableList()),
                outputTypes,
                limit,
                aggregatedMemoryContext,
                yieldSignal);
    }

    /**
     * Merges sorted pages into pages that are finished when they are full. Rows selected one after another
     * from the same page are copied together, so an output page can exceed the page size limit by the rows
     * of at most one input page.
     */
    public static WorkProcessor<Page> mergeSortedPages(
            List<WorkProcessor<Page>> pageProducers,
            PageWithPositionComparator comparator,
            List<Integer> outputChannels,
            List<Type> outputTypes,
            OptionalLong limit,
            AggregatedMemoryContext aggregatedMemoryContext,
            DriverYieldSignal yieldSignal)
    {
        checkArgument(limit.isEmpty() || limit.orElseThrow() >= 0, "limit is negative");
        if (limit.isPresent() && limit.orElseThrow() == 0) {
            return WorkProcessor.of();
        }
        return WorkProcessor.create(new MergeProcess(pageProducers, comparator, outputChannels, outputTypes, WHEN_FULL, false, aggregatedMemoryContext, yieldSignal, limit));
    }

    /**
     * Merges sorted pages into pages that are finished when {@code pageBreakPredicate} asks for it.
     */
    public static WorkProcessor<Page> mergeSortedPages(
            List<WorkProcessor<Page>> pageProducers,
            PageWithPositionComparator comparator,
            List<Integer> outputChannels,
            List<Type> outputTypes,
            PageBreakPredicate pageBreakPredicate,
            boolean updateMemoryAfterEveryPosition,
            AggregatedMemoryContext aggregatedMemoryContext,
            DriverYieldSignal yieldSignal)
    {
        return WorkProcessor.create(new MergeProcess(pageProducers, comparator, outputChannels, outputTypes, pageBreakPredicate, updateMemoryAfterEveryPosition, aggregatedMemoryContext, yieldSignal, OptionalLong.empty()));
    }

    @FunctionalInterface
    public interface PageBreakPredicate
    {
        /**
         * Tests whether the page that is being built has to be finished before the given row is appended to it.
         * It is called once for every row, in the output order, after all the preceding rows were appended.
         * Using a custom predicate disables copying rows in runs and in batches so that every row can be tested.
         */
        boolean test(PageBuilder pageBuilder, Page page, int position);
    }

    /**
     * Merges sorted sources with a tournament tree of losers. Every internal node of the tree remembers the source
     * that lost the match played in that node, and the source that won all of its matches has the next output row.
     * Once that row is replaced with the next row of the same source, only the matches between the leaf of that source
     * and the root are replayed, which takes a single comparison per tree level. Equal rows are returned in the order
     * of their sources.
     */
    private static final class MergeProcess
            implements WorkProcessor.Process<Page>
    {
        private static final int NO_SOURCE = -1;
        // the yield signal is volatile, so it is not read for every row
        private static final int ROWS_PER_YIELD_CHECK = 1024;
        // makes a finished source lose against every row with a smaller sort key prefix without looking at its page
        private static final long FINISHED_SOURCE_PREFIX = Long.MAX_VALUE;

        private final List<WorkProcessor<Page>> sources;
        private final PageWithPositionComparator comparator;
        private final int[] outputChannels;
        private final PageBreakPredicate pageBreakPredicate;
        // rows can be copied in runs and in batches only when the page break predicate does not have to see every row
        private final boolean allowBulkCopy;
        private final boolean updateMemoryAfterEveryPosition;
        private final DriverYieldSignal yieldSignal;
        private final PageBuilder pageBuilder;
        private final LocalMemoryContext outputMemoryContext;
        private final LocalMemoryContext[] sourceMemoryContexts;

        // head row of every source: its page, which is null when the source is finished or between pages,
        // position and sort key prefix
        private final Page[] pages;
        private final int[] positions;
        private final long[] sortKeyPrefixes;

        // source that lost the match played in an internal node, the root is at index 1
        // and the leaf of a source is at index sources.size() + source
        private final int[] losers;
        private boolean treeBuilt;
        private int winner;
        // source that has to load its next page before the next winner is known, at first every source in turn
        private int pendingSource;

        // rows selected one after another from the same page that are not copied to the page builder yet
        private int runSource = NO_SOURCE;
        private int runStart;
        private int runLength;
        // number of runs in the page that is being built
        private int pageRunCount;
        private final RowBatch batch;

        private long remaining;
        private boolean lastProcessYielded;

        private MergeProcess(
                List<WorkProcessor<Page>> pageProducers,
                PageWithPositionComparator comparator,
                List<Integer> outputChannels,
                List<Type> outputTypes,
                PageBreakPredicate pageBreakPredicate,
                boolean updateMemoryAfterEveryPosition,
                AggregatedMemoryContext aggregatedMemoryContext,
                DriverYieldSignal yieldSignal,
                OptionalLong limit)
        {
            this.sources = ImmutableList.copyOf(requireNonNull(pageProducers, "pageProducers is null"));
            checkArgument(!sources.isEmpty(), "There must be at least one page producer");
            this.comparator = requireNonNull(comparator, "comparator is null");
            this.outputChannels = Ints.toArray(requireNonNull(outputChannels, "outputChannels is null"));
            this.pageBreakPredicate = requireNonNull(pageBreakPredicate, "pageBreakPredicate is null");
            this.allowBulkCopy = pageBreakPredicate == WHEN_FULL;
            this.updateMemoryAfterEveryPosition = updateMemoryAfterEveryPosition;
            this.yieldSignal = requireNonNull(yieldSignal, "yieldSignal is null");
            requireNonNull(outputTypes, "outputTypes is null");
            checkArgument(this.outputChannels.length == outputTypes.size(), "outputChannels and outputTypes must be the same size");
            this.pageBuilder = new PageBuilder(outputTypes);
            requireNonNull(aggregatedMemoryContext, "aggregatedMemoryContext is null");
            this.outputMemoryContext = aggregatedMemoryContext.newLocalMemoryContext(MergeSortedPages.class.getSimpleName());
            this.sourceMemoryContexts = new LocalMemoryContext[sources.size()];
            for (int source = 0; source < sourceMemoryContexts.length; source++) {
                sourceMemoryContexts[source] = aggregatedMemoryContext.newLocalMemoryContext(MergeSortedPages.class.getSimpleName());
            }
            remaining = limit.orElse(-1);
            this.pages = new Page[sources.size()];
            this.positions = new int[sources.size()];
            this.sortKeyPrefixes = new long[sources.size()];
            this.losers = new int[sources.size()];
            this.batch = new RowBatch(pages, this.outputChannels, outputTypes, pageBuilder);
        }

        @Override
        public ProcessState<Page> process()
        {
            if (remaining == 0) {
                return finish();
            }
            if (!lastProcessYielded && yieldSignal.isSet()) {
                lastProcessYielded = true;
                return ProcessState.yielded();
            }
            // when the previous call yielded, this one makes progress even if the yield signal is still set
            lastProcessYielded = false;

            int rowsUntilYieldCheck = ROWS_PER_YIELD_CHECK;
            while (true) {
                if (pendingSource != NO_SOURCE && !loadPendingSource()) {
                    WorkProcessor<Page> source = sources.get(pendingSource);
                    if (source.isBlocked()) {
                        return ProcessState.blocked(source.getBlockedFuture());
                    }
                    return ProcessState.yielded();
                }

                int source = winner;
                Page page = pages[source];
                if (page == null) {
                    // a finished source wins only when all the other sources are finished too
                    return finish();
                }
                int position = positions[source];

                if (allowBulkCopy && source == runSource) {
                    runLength++;
                    advance(source, page, position);
                }
                else {
                    finishRun();
                    Page outputPage = null;
                    if (pageBreakPredicate.test(pageBuilder, page, position)) {
                        outputPage = buildPage();
                        if (allowBulkCopy) {
                            batch.updateShouldBatchRows(outputPage.getPositionCount(), pageRunCount);
                        }
                        pageRunCount = 0;
                    }
                    runSource = source;
                    runStart = position;
                    runLength = 1;
                    pageRunCount++;
                    advance(source, page, position);
                    if (outputPage != null) {
                        return ProcessState.ofResult(outputPage);
                    }
                }

                if (remaining == 0) {
                    return finish();
                }
                rowsUntilYieldCheck--;
                if (rowsUntilYieldCheck == 0) {
                    if (yieldSignal.isSet()) {
                        lastProcessYielded = true;
                        return ProcessState.yielded();
                    }
                    rowsUntilYieldCheck = ROWS_PER_YIELD_CHECK;
                }
            }
        }

        /**
         * Loads the next page of the pending source or marks the source as finished.
         * Returns false when the source is blocked or yielded.
         */
        private boolean loadPendingSource()
        {
            while (true) {
                WorkProcessor<Page> source = sources.get(pendingSource);
                if (!source.process()) {
                    sourceMemoryContexts[pendingSource].setBytes(0);
                    return false;
                }

                if (source.isFinished()) {
                    sortKeyPrefixes[pendingSource] = FINISHED_SOURCE_PREFIX;
                    sourceMemoryContexts[pendingSource].close();
                }
                else {
                    Page page = source.getResult();
                    if (page.getPositionCount() == 0) {
                        sourceMemoryContexts[pendingSource].setBytes(0);
                        continue;
                    }
                    pages[pendingSource] = page;
                    positions[pendingSource] = 0;
                    if (sources.size() > 1) {
                        sortKeyPrefixes[pendingSource] = comparator.sortKeyPrefix(page, 0);
                    }
                    sourceMemoryContexts[pendingSource].setBytes(page.getRetainedSizeInBytes());
                }

                if (treeBuilt) {
                    replayMatches(pendingSource);
                    pendingSource = NO_SOURCE;
                    return true;
                }
                // matches can be played only when the head row of every source is known
                pendingSource++;
                if (pendingSource == sources.size()) {
                    buildTree();
                    pendingSource = NO_SOURCE;
                    return true;
                }
            }
        }

        private void advance(int source, Page page, int position)
        {
            if (remaining > 0 && --remaining == 0) {
                // Copy the last rows before releasing partly read pages. No source needs to be polled again.
                copySelectedRows();
                for (int index = 0; index < pages.length; index++) {
                    pages[index] = null;
                    sourceMemoryContexts[index].close();
                }
                return;
            }
            int nextPosition = position + 1;
            if (nextPosition < page.getPositionCount()) {
                positions[source] = nextPosition;
                if (sources.size() > 1) {
                    sortKeyPrefixes[source] = comparator.sortKeyPrefix(page, nextPosition);
                }
                replayMatches(source);
                return;
            }

            // rows selected from the page have to be copied before the page is released
            copySelectedRows();
            pages[source] = null;
            batch.releasePage(source);
            pendingSource = source;
        }

        private ProcessState<Page> finish()
        {
            copySelectedRows();
            if (pageBuilder.isEmpty()) {
                outputMemoryContext.close();
                return ProcessState.finished();
            }
            return ProcessState.ofResult(buildPage());
        }

        /**
         * Copies the batch and the current run, so that all selected rows are in the page builder afterwards.
         */
        private void copySelectedRows()
        {
            // the rows of the batch were selected before the current run
            batch.copyRows();
            if (runLength > 0) {
                appendRun();
            }
        }

        private void finishRun()
        {
            if (runLength == 0) {
                return;
            }

            if (batch.tryAddRun(runSource, runStart, runLength)) {
                runSource = NO_SOURCE;
                runLength = 0;
                return;
            }
            // earlier rows have to be copied first
            batch.copyRows();
            appendRun();
        }

        private void appendRun()
        {
            Page runPage = pages[runSource];
            if (runLength == 1) {
                // append the underlying value directly without going through the encoded block
                for (int channel = 0; channel < outputChannels.length; channel++) {
                    Block block = runPage.getBlock(outputChannels[channel]);
                    pageBuilder.getBlockBuilder(channel).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(runStart));
                }
            }
            else {
                for (int channel = 0; channel < outputChannels.length; channel++) {
                    pageBuilder.getBlockBuilder(channel).appendBlockRange(runPage.getBlock(outputChannels[channel]), runStart, runLength);
                }
            }
            pageBuilder.declarePositions(runLength);
            runSource = NO_SOURCE;
            runLength = 0;

            if (updateMemoryAfterEveryPosition) {
                outputMemoryContext.setBytes(pageBuilder.getRetainedSizeInBytes());
            }
        }

        private Page buildPage()
        {
            // the batch is copied before a run is appended directly, so a page never gets full with rows left in the batch
            checkState(batch.isEmpty(), "Page is built before all of its rows are copied");
            if (!updateMemoryAfterEveryPosition) {
                // update memory usage just before producing page to cap from top
                outputMemoryContext.setBytes(pageBuilder.getRetainedSizeInBytes());
            }
            Page page = pageBuilder.build();
            pageBuilder.reset();
            if (updateMemoryAfterEveryPosition) {
                outputMemoryContext.setBytes(pageBuilder.getRetainedSizeInBytes());
            }
            return page;
        }

        private void buildTree()
        {
            int sourceCount = sources.size();
            // source that won the match played in a node, leaves are in the second half
            int[] winners = new int[2 * sourceCount];
            for (int source = 0; source < sourceCount; source++) {
                winners[sourceCount + source] = source;
            }
            for (int node = sourceCount - 1; node > 0; node--) {
                int left = winners[2 * node];
                int right = winners[2 * node + 1];
                if (precedes(left, right)) {
                    winners[node] = left;
                    losers[node] = right;
                }
                else {
                    winners[node] = right;
                    losers[node] = left;
                }
            }
            winner = winners[1];
            treeBuilt = true;
        }

        private void replayMatches(int source)
        {
            int candidate = source;
            for (int node = (sources.size() + source) >>> 1; node > 0; node >>>= 1) {
                int loser = losers[node];
                if (precedes(loser, candidate)) {
                    losers[node] = candidate;
                    candidate = loser;
                }
            }
            winner = candidate;
        }

        private boolean precedes(int first, int second)
        {
            long firstPrefix = sortKeyPrefixes[first];
            long secondPrefix = sortKeyPrefixes[second];
            if (firstPrefix != secondPrefix) {
                return firstPrefix < secondPrefix;
            }

            Page firstPage = pages[first];
            if (firstPage == null) {
                return false;
            }
            Page secondPage = pages[second];
            if (secondPage == null) {
                return true;
            }
            int comparison = comparator.compareTo(firstPage, positions[first], secondPage, positions[second]);
            if (comparison != 0) {
                return comparison < 0;
            }
            return first < second;
        }
    }

    /**
     * Rows that are copied to the page builder together, column by column. The batch refers to the current pages of the
     * sources, so it has to be copied before any of these pages is released.
     */
    private static final class RowBatch
    {
        // collecting rows costs the same for any number of columns, and fewer columns do not make up for it
        private static final int MIN_CHANNELS = 4;
        // runs of this average length or longer are copied faster one run at a time
        private static final int AVERAGE_RUN_LIMIT = 3;
        // copying a batch looks at each of its sources for every column, and a few rows per source do not make up for it
        private static final int MIN_ROWS_PER_SOURCE = 8;
        // keeps the arrays small
        private static final int MAX_ROWS = 1024;
        // fewer rows are copied only when their exact size, and not just its upper bound, fills the page
        private static final int MIN_ROWS_FOR_SIZE_BOUND = 256;
        // row size bound of a page whose blocks only estimate the size of a row, so that a batch could get far too large
        private static final long UNKNOWN_ROW_SIZE = -1;

        // current page of every source, updated by the merge
        private final Page[] pages;
        private final int[] outputChannels;
        private final PageBuilder pageBuilder;
        // bytes that the fixed width columns of a row add to the page builder
        private final int fixedWidthRowSizeInBytes;
        // input channels of the other output columns
        private final int[] variableWidthChannels;

        // whether the rows of the page that is being built are batched
        private boolean shouldBatchRows;

        // the arrays are allocated when rows are batched for the first time
        private int[] rowSources;
        private int[] rowPositions;
        private int rowCount;
        // distinct sources of the rows, as a mask and as a list
        private boolean[] sourceInBatch;
        private int[] batchSources;
        private int batchSourceCount;

        // size of the rows as their blocks report it, an upper bound unless the size is exact
        private long sizeInBytes;
        private boolean sizeExact;
        // upper bound of the size of a row in the current page of every source, zero when not computed yet
        private long[] rowSizeBounds;

        // scratch arrays for copying a column
        private Block[] sourceBlocks;
        private ValueBlock[] sourceValueBlocks;
        private int[] valuePositions;

        public RowBatch(Page[] pages, int[] outputChannels, List<Type> outputTypes, PageBuilder pageBuilder)
        {
            this.pages = requireNonNull(pages, "pages is null");
            this.outputChannels = requireNonNull(outputChannels, "outputChannels is null");
            this.pageBuilder = requireNonNull(pageBuilder, "pageBuilder is null");
            int fixedWidthRowSizeInBytes = 0;
            IntStream.Builder variableWidthChannels = IntStream.builder();
            for (int channel = 0; channel < outputChannels.length; channel++) {
                if (outputTypes.get(channel) instanceof FixedWidthType fixedWidthType) {
                    // the page size counts one byte per value for nulls
                    fixedWidthRowSizeInBytes += fixedWidthType.getFixedSize() + Byte.BYTES;
                }
                else {
                    variableWidthChannels.add(outputChannels[channel]);
                }
            }
            this.fixedWidthRowSizeInBytes = fixedWidthRowSizeInBytes;
            this.variableWidthChannels = variableWidthChannels.build().toArray();
        }

        /**
         * Decides whether the rows of the next page are batched. Rows usually keep interleaving like in the finished page.
         */
        public void updateShouldBatchRows(int pageRowCount, int pageRunCount)
        {
            // TODO: account for small source pages, because a batch has to be copied whenever one of its pages is released
            shouldBatchRows = outputChannels.length >= MIN_CHANNELS &&
                    pageRowCount < (long) pageRunCount * AVERAGE_RUN_LIMIT &&
                    min(pageRowCount, MAX_ROWS) >= (long) pages.length * MIN_ROWS_PER_SOURCE;
            if (shouldBatchRows && rowSources == null) {
                rowSources = new int[MAX_ROWS];
                rowPositions = new int[MAX_ROWS];
                sourceInBatch = new boolean[pages.length];
                batchSources = new int[pages.length];
                rowSizeBounds = new long[pages.length];
                sourceBlocks = new Block[pages.length];
                sourceValueBlocks = new ValueBlock[pages.length];
                valuePositions = new int[MAX_ROWS];
            }
        }

        public boolean isEmpty()
        {
            return rowCount == 0;
        }

        /**
         * Adds rows of the current page of a source, unless rows are not batched, their size is unknown, or there is
         * no room for them.
         */
        public boolean tryAddRun(int source, int start, int length)
        {
            if (!shouldBatchRows || length > MAX_ROWS - rowCount) {
                return false;
            }

            if (!sourceInBatch[source]) {
                if (rowSizeBounds[source] == 0) {
                    rowSizeBounds[source] = computeRowSizeBound(pages[source]);
                }
                if (rowSizeBounds[source] == UNKNOWN_ROW_SIZE) {
                    return false;
                }
                sourceInBatch[source] = true;
                batchSources[batchSourceCount] = source;
                batchSourceCount++;
            }
            for (int index = 0; index < length; index++) {
                rowSources[rowCount + index] = source;
                rowPositions[rowCount + index] = start + index;
            }
            rowCount += length;
            if (sizeExact) {
                sizeInBytes += computeSizeInBytes(rowCount - length, rowCount);
            }
            else {
                sizeInBytes += length * rowSizeBounds[source];
            }

            // the bound is far too high when a source page has a few large values, and trusting it would make the batches tiny
            if (!sizeExact && rowCount < MIN_ROWS_FOR_SIZE_BOUND && fillsPage()) {
                sizeInBytes = computeSizeInBytes(0, rowCount);
                sizeExact = true;
            }
            // Rows that fill the page have to be copied before more rows are added. Copying them too early does no harm,
            // because a page is finished based on the size of the rows in the page builder.
            if (rowCount == MAX_ROWS || fillsPage()) {
                copyRows();
            }
            return true;
        }

        /**
         * Forgets the current page of a source.
         */
        public void releasePage(int source)
        {
            if (rowSizeBounds != null) {
                rowSizeBounds[source] = 0;
            }
        }

        public void copyRows()
        {
            if (rowCount == 0) {
                return;
            }

            for (int channel = 0; channel < outputChannels.length; channel++) {
                copyColumn(pageBuilder.getBlockBuilder(channel), outputChannels[channel]);
            }
            pageBuilder.declarePositions(rowCount);

            for (int index = 0; index < batchSourceCount; index++) {
                int source = batchSources[index];
                sourceInBatch[source] = false;
                // do not hold on to the pages
                sourceBlocks[source] = null;
                sourceValueBlocks[source] = null;
            }
            batchSourceCount = 0;
            rowCount = 0;
            sizeInBytes = 0;
            sizeExact = false;
        }

        private boolean fillsPage()
        {
            return pageBuilder.getSizeInBytes() + sizeInBytes >= DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
        }

        private void copyColumn(BlockBuilder blockBuilder, int inputChannel)
        {
            boolean encoded = false;
            for (int index = 0; index < batchSourceCount; index++) {
                int source = batchSources[index];
                Block block = pages[source].getBlock(inputChannel);
                sourceBlocks[source] = block;
                sourceValueBlocks[source] = block.getUnderlyingValueBlock();
                encoded |= !(block instanceof ValueBlock);
            }

            int[] positions = rowPositions;
            if (encoded) {
                positions = valuePositions;
                for (int row = 0; row < rowCount; row++) {
                    positions[row] = switch (sourceBlocks[rowSources[row]]) {
                        case DictionaryBlock dictionaryBlock -> dictionaryBlock.getRawIds()[dictionaryBlock.getRawIdsOffset() + rowPositions[row]];
                        case RunLengthEncodedBlock _ -> 0;
                        case ValueBlock _ -> rowPositions[row];
                    };
                }
            }
            blockBuilder.appendPositions(sourceValueBlocks, rowSources, positions, 0, rowCount);
        }

        private long computeSizeInBytes(int startRow, int endRow)
        {
            long sizeInBytes = (long) (endRow - startRow) * fixedWidthRowSizeInBytes;
            for (int inputChannel : variableWidthChannels) {
                for (int row = startRow; row < endRow; row++) {
                    // a dictionary block knows the exact size of a single position, but only estimates the size of several
                    sizeInBytes += pages[rowSources[row]].getBlock(inputChannel).getRegionSizeInBytes(rowPositions[row], 1);
                }
            }
            return sizeInBytes;
        }

        private long computeRowSizeBound(Page page)
        {
            long sizeInBytes = fixedWidthRowSizeInBytes;
            for (int inputChannel : variableWidthChannels) {
                Block block = page.getBlock(inputChannel);
                if (hasDictionaryInCollection(block, false)) {
                    return UNKNOWN_ROW_SIZE;
                }
                sizeInBytes += maxValueSizeInBytes(block);
            }
            return sizeInBytes;
        }

        /**
         * Tests whether the elements of an array or a map are in a dictionary. The size of an array or a map is the size
         * of a region of its elements, and a dictionary block estimates that from the average size of its values.
         */
        private static boolean hasDictionaryInCollection(Block block, boolean insideCollection)
        {
            return switch (block) {
                case DictionaryBlock dictionaryBlock -> insideCollection || hasDictionaryInCollection(dictionaryBlock.getDictionary(), false);
                case RunLengthEncodedBlock runLengthEncodedBlock -> hasDictionaryInCollection(runLengthEncodedBlock.getValue(), insideCollection);
                case ArrayBlock arrayBlock -> hasDictionaryInCollection(arrayBlock.getRawElementBlock(), true);
                case MapBlock mapBlock -> hasDictionaryInCollection(mapBlock.getRawKeyBlock(), true) || hasDictionaryInCollection(mapBlock.getRawValueBlock(), true);
                case RowBlock rowBlock -> {
                    for (Block field : rowBlock.getRawFieldBlocks()) {
                        if (hasDictionaryInCollection(field, insideCollection)) {
                            yield true;
                        }
                    }
                    yield false;
                }
                case VariantBlock variantBlock -> hasDictionaryInCollection(variantBlock.getRawMetadata(), insideCollection) || hasDictionaryInCollection(variantBlock.getRawValues(), insideCollection);
                case ValueBlock _ -> false;
            };
        }

        private static long maxValueSizeInBytes(Block block)
        {
            return switch (block) {
                case RunLengthEncodedBlock runLengthEncodedBlock -> runLengthEncodedBlock.getValue().getSizeInBytes();
                // a dictionary can be shared by many pages, so its size is not limited by the rows of this page
                case DictionaryBlock dictionaryBlock when dictionaryBlock.getDictionary().getPositionCount() <= dictionaryBlock.getPositionCount() -> maxValueSizeInBytes(dictionaryBlock.getDictionary());
                case VariableWidthBlock variableWidthBlock -> {
                    int[] offsets = variableWidthBlock.getRawOffsets();
                    int offsetBase = variableWidthBlock.getRawArrayBase();
                    int maxLength = 0;
                    for (int position = 0; position < variableWidthBlock.getPositionCount(); position++) {
                        maxLength = max(maxLength, offsets[offsetBase + position + 1] - offsets[offsetBase + position]);
                    }
                    yield (long) maxLength + Integer.BYTES + Byte.BYTES;
                }
                case DictionaryBlock _, ValueBlock _ -> {
                    long maxSizeInBytes = 0;
                    for (int position = 0; position < block.getPositionCount(); position++) {
                        maxSizeInBytes = max(maxSizeInBytes, block.getRegionSizeInBytes(position, 1));
                    }
                    yield maxSizeInBytes;
                }
            };
        }
    }
}
