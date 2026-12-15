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

import com.google.common.collect.ImmutableList;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessor.TransformationState;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.WorkProcessor.TransformationState.finished;
import static io.trino.operator.WorkProcessor.TransformationState.needsMoreData;
import static io.trino.operator.WorkProcessor.TransformationState.ofResult;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.util.Objects.requireNonNull;

/**
 * This class is intended to be used right after the PageProcessor to ensure
 * that the size of the pages returned by FilterAndProject and ScanFilterAndProject
 * is big enough so it does not introduce considerable synchronization overhead.
 * <p>
 * As long as the input page contains more than {@link MergePagesTransformation#minRowCount} rows
 * or is bigger than {@link MergePagesTransformation#minPageSizeInBytes} it is returned as is without
 * additional memory copy.
 * <p>
 * The page data that has been buffered so far before receiving a "big" page is being flushed
 * before transferring a "big" page.
 * <p>
 * Although it is still possible that the {@link MergePages} may return a tiny page,
 * this situation is considered to be rare due to the assumption that filter selectivity may not
 * vary a lot based on the particular input page.
 * <p>
 * Considering the CPU time required to process(filter, project) a full (~1MB) page returned by a
 * connector, the CPU cost of memory copying (&lt; 50kb, &lt; 1024 rows) is supposed to be negligible.
 * <p>
 * When the output feeds a limit directly, buffering can hold rows the limit is waiting for.
 * Once the rows received reach that limit, including rows of big pages returned as is,
 * the buffered rows are flushed. The limit itself still truncates the output and decides
 * when the input is no longer needed.
 */
public final class MergePages
{
    private static final int MAX_MIN_PAGE_SIZE = 1024 * 1024;

    private MergePages() {}

    /**
     * @param downstreamLimit the row count of a limit that directly consumes the output, if any
     */
    public static WorkProcessor<Page> mergePages(
            Iterable<? extends Type> types,
            long minPageSizeInBytes,
            int minRowCount,
            OptionalLong downstreamLimit,
            WorkProcessor<Page> pages,
            AggregatedMemoryContext memoryContext)
    {
        return mergePages(types, minPageSizeInBytes, minRowCount, DEFAULT_MAX_PAGE_SIZE_IN_BYTES, downstreamLimit, pages, memoryContext);
    }

    public static WorkProcessor<Page> mergePages(
            Iterable<? extends Type> types,
            long minPageSizeInBytes,
            int minRowCount,
            int maxPageSizeInBytes,
            OptionalLong downstreamLimit,
            WorkProcessor<Page> pages,
            AggregatedMemoryContext memoryContext)
    {
        List<Type> typeList = ImmutableList.copyOf(requireNonNull(types, "types is null"));
        requireNonNull(downstreamLimit, "downstreamLimit is null");
        downstreamLimit.ifPresent(limit -> checkArgument(limit >= 0, "downstreamLimit must be greater or equal than zero"));
        long remainingRows = downstreamLimit.orElse(Long.MAX_VALUE);

        WorkProcessor.Transformation<Page, Page> mergingTransform;
        if (typeList.isEmpty()) {
            // position count only mode
            mergingTransform = new MergePositionCountPagesTransformation(minRowCount, remainingRows);
        }
        else {
            mergingTransform = new MergePagesTransformation(
                    typeList,
                    minPageSizeInBytes,
                    minRowCount,
                    maxPageSizeInBytes,
                    remainingRows,
                    memoryContext.newLocalMemoryContext(MergePages.class.getSimpleName()));
        }
        return pages.transform(mergingTransform);
    }

    private static class MergePositionCountPagesTransformation
            implements WorkProcessor.Transformation<Page, Page>
    {
        private final int minRowCount;
        private int currentRowCount;
        private long remainingRows;
        private Page queuedPage;

        private MergePositionCountPagesTransformation(int minRowCount, long remainingRows)
        {
            checkArgument(minRowCount >= 0, "minRowCount must be greater or equal than zero");
            this.minRowCount = minRowCount;
            this.remainingRows = remainingRows;
        }

        @Override
        public TransformationState<Page> process(Page inputPage)
        {
            if (queuedPage != null) {
                Page output = queuedPage;
                queuedPage = null;
                return ofResult(output);
            }
            if (inputPage == null) {
                if (currentRowCount == 0) {
                    return finished();
                }
                return ofResult(flush(), false);
            }

            int inputPositions = inputPage.getPositionCount();
            remainingRows -= inputPositions;
            if (inputPositions > Integer.MAX_VALUE - currentRowCount) {
                // The counts need separate pages. At the limit, deliver both without fetching more input.
                if (remainingRows <= 0) {
                    queuedPage = flush();
                    return ofResult(inputPage, false);
                }
                return ofResult(inputPage);
            }
            if (remainingRows <= 0) {
                if (currentRowCount == 0) {
                    return ofResult(inputPage);
                }
                currentRowCount += inputPositions;
                return ofResult(flush());
            }
            // Prefer to reuse input page instances directly if they're not too small
            if (inputPositions >= minRowCount) {
                return ofResult(inputPage);
            }
            // Accumulate small pages until we can emit the target output size
            currentRowCount += inputPositions;
            if (currentRowCount >= MAX_BATCH_SIZE) {
                currentRowCount -= MAX_BATCH_SIZE;
                return ofResult(new Page(MAX_BATCH_SIZE));
            }
            return needsMoreData();
        }

        private Page flush()
        {
            Page page = new Page(currentRowCount);
            currentRowCount = 0;
            return page;
        }
    }

    private static class MergePagesTransformation
            implements WorkProcessor.Transformation<Page, Page>
    {
        private final List<Type> types;
        private final long minPageSizeInBytes;
        private final int minRowCount;
        private final LocalMemoryContext memoryContext;
        private final PageBuilder pageBuilder;

        private Page queuedPage;
        private long remainingRows;

        private MergePagesTransformation(List<Type> types, long minPageSizeInBytes, int minRowCount, int maxPageSizeInBytes, long remainingRows, LocalMemoryContext memoryContext)
        {
            this.types = ImmutableList.copyOf(requireNonNull(types, "types is null"));
            checkArgument(minPageSizeInBytes >= 0, "minPageSizeInBytes must be greater or equal than zero");
            checkArgument(minRowCount >= 0, "minRowCount must be greater or equal than zero");
            checkArgument(maxPageSizeInBytes > 0, "maxPageSizeInBytes must be greater than zero");
            checkArgument(maxPageSizeInBytes >= minPageSizeInBytes, "maxPageSizeInBytes must be greater or equal than minPageSizeInBytes");
            checkArgument(minPageSizeInBytes <= MAX_MIN_PAGE_SIZE, "minPageSizeInBytes must be less or equal than %s", MAX_MIN_PAGE_SIZE);
            this.minPageSizeInBytes = minPageSizeInBytes;
            this.minRowCount = minRowCount;
            this.remainingRows = remainingRows;
            this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
            pageBuilder = PageBuilder.withMaxPageSize(maxPageSizeInBytes, this.types);
        }

        @Override
        public TransformationState<Page> process(Page inputPage)
        {
            if (queuedPage != null) {
                Page output = queuedPage;
                queuedPage = null;
                memoryContext.setBytes(pageBuilder.getRetainedSizeInBytes());
                return ofResult(output);
            }

            boolean inputFinished = inputPage == null;
            if (inputFinished) {
                if (pageBuilder.isEmpty()) {
                    memoryContext.close();
                    return finished();
                }

                return ofResult(flush(), false);
            }

            // a queued page is presented again, but it is counted only here
            remainingRows -= inputPage.getPositionCount();

            // TODO: merge low cardinality blocks lazily
            if (inputPage.getPositionCount() >= minRowCount || inputPage.getSizeInBytes() >= minPageSizeInBytes) {
                if (pageBuilder.isEmpty()) {
                    return ofResult(inputPage);
                }

                Page output = pageBuilder.build();
                pageBuilder.reset();
                // inputPage is preserved until next process(...) call
                queuedPage = inputPage;
                memoryContext.setBytes(pageBuilder.getRetainedSizeInBytes() + inputPage.getRetainedSizeInBytes());
                return ofResult(output, false);
            }

            appendPage(inputPage);

            // once the downstream limit can be satisfied, return every buffered row
            if (pageBuilder.isFull() || remainingRows <= 0) {
                return ofResult(flush());
            }

            memoryContext.setBytes(pageBuilder.getRetainedSizeInBytes());
            return needsMoreData();
        }

        private void appendPage(Page page)
        {
            pageBuilder.declarePositions(page.getPositionCount());
            for (int channel = 0; channel < types.size(); channel++) {
                Block rawBlock = page.getBlock(channel);
                pageBuilder.getBlockBuilder(channel).appendBlockRange(rawBlock, 0, rawBlock.getPositionCount());
            }
        }

        private Page flush()
        {
            Page output = pageBuilder.build();
            pageBuilder.reset();
            memoryContext.setBytes(pageBuilder.getRetainedSizeInBytes());
            return output;
        }
    }
}
