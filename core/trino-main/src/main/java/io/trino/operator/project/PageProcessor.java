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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.trino.annotation.NotThreadSafe;
import io.trino.array.ReferenceCountMap;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.DictionaryId;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.columnar.FilterEvaluator;
import io.trino.sql.gen.columnar.SelectAllEvaluator;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Function;
import java.util.function.ObjLongConsumer;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.base.Verify.verifyNotNull;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.WorkProcessor.ProcessState.finished;
import static io.trino.operator.WorkProcessor.ProcessState.ofResult;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.block.DictionaryId.randomDictionaryId;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

@NotThreadSafe
public class PageProcessor
{
    public static final int MAX_BATCH_SIZE = 8 * 1024;
    static final int MAX_PAGE_SIZE_IN_BYTES = 16 * 1024 * 1024;
    static final int MIN_PAGE_SIZE_IN_BYTES = 4 * 1024 * 1024;

    private final DictionarySourceIdFunction dictionarySourceIdFunction = new DictionarySourceIdFunction();
    private final Optional<FilterEvaluator> filterEvaluator;
    private final Optional<Supplier<FilterEvaluator>> dynamicFilterSupplier;
    private final List<PageProjection> projections;
    // keyed by the first projection of the group
    private final Map<Integer, PageProjectionGroup> projectionGroups;
    // identity projections return a subset of the input page and cannot expand output size
    private final boolean identityProjections;

    private FilterEvaluator dynamicFilterEvaluator;
    private int projectBatchSize;
    // Every element is its own index. Grows to the largest page
    private int[] identityPositions = new int[0];

    public PageProcessor(Optional<FilterEvaluator> filterEvaluator, Optional<Supplier<FilterEvaluator>> dynamicFilterSupplier, List<? extends PageProjection> projections, OptionalInt initialBatchSize)
    {
        this(filterEvaluator, dynamicFilterSupplier, projections, ImmutableList.of(), initialBatchSize);
    }

    public PageProcessor(
            Optional<FilterEvaluator> filterEvaluator,
            Optional<Supplier<FilterEvaluator>> dynamicFilterSupplier,
            List<? extends PageProjection> projections,
            List<PageProjectionGroup> projectionGroups,
            OptionalInt initialBatchSize)
    {
        this.filterEvaluator = requireNonNull(filterEvaluator, "filterEvaluator is null");
        this.dynamicFilterSupplier = requireNonNull(dynamicFilterSupplier, "dynamicFilterSupplier is null");
        this.identityProjections = !projections.isEmpty() && projections.stream().allMatch(InputPageProjection.class::isInstance);
        this.projections = projections.stream()
                .map(projection -> {
                    // input projections preserve the encoding of their input on their own
                    if (projection.getInputChannels().size() == 1 && projection.isDeterministic() && !(projection instanceof InputPageProjection)) {
                        return new DictionaryAwarePageProjection(projection, dictionarySourceIdFunction);
                    }
                    return projection;
                })
                .collect(toImmutableList());
        this.projectionGroups = projectionGroups.stream()
                .collect(toImmutableMap(group -> group.getProjectionIndexes().getFirst(), identity()));
        if (identityProjections) {
            this.projectBatchSize = MAX_BATCH_SIZE;
        }
        else {
            this.projectBatchSize = initialBatchSize.orElse(1);
        }
    }

    @VisibleForTesting
    public PageProcessor(Optional<FilterEvaluator> filterEvaluator, List<? extends PageProjection> projections)
    {
        this(filterEvaluator, Optional.empty(), projections, OptionalInt.of(1));
    }

    @VisibleForTesting
    public Iterator<Optional<Page>> process(ConnectorSession session, LocalMemoryContext memoryContext, SourcePage page)
    {
        WorkProcessor<Page> processor = createWorkProcessor(session, memoryContext, new PageProcessorMetrics(), page);
        return processor.yieldingIterator();
    }

    public WorkProcessor<Page> createWorkProcessor(
            ConnectorSession session,
            LocalMemoryContext memoryContext,
            PageProcessorMetrics metrics,
            SourcePage page)
    {
        // limit the scope of the dictionary ids to just one page
        dictionarySourceIdFunction.reset();

        if (page.getPositionCount() == 0) {
            return WorkProcessor.of();
        }

        if (dynamicFilterEvaluator == null) {
            dynamicFilterEvaluator = dynamicFilterSupplier.map(Supplier::get).orElse(new SelectAllEvaluator());
        }
        SelectedPositions selectedPositions = positionsRange(0, page.getPositionCount());
        if (dynamicFilterSupplier.isPresent()) {
            FilterEvaluator.SelectionResult dynamicFilterResult = dynamicFilterEvaluator.evaluate(session, selectedPositions, page);
            selectedPositions = dynamicFilterResult.selectedPositions();
            metrics.recordDynamicFilterMetrics(dynamicFilterResult.filterTimeNanos(), selectedPositions.size());
        }

        if (filterEvaluator.isPresent()) {
            FilterEvaluator.SelectionResult filterResult = filterEvaluator.get().evaluate(session, selectedPositions, page);
            selectedPositions = filterResult.selectedPositions();
            metrics.recordFilterTime(filterResult.filterTimeNanos());
        }

        if (selectedPositions.isEmpty()) {
            return WorkProcessor.of();
        }

        if (projections.isEmpty()) {
            // retained memory for empty page is negligible
            return WorkProcessor.of(new Page(selectedPositions.size()));
        }

        // Also done when all positions remain, as it tells the page that the columns not loaded by the filters are needed
        int[] positions = selectedPositions.isList() ? selectedPositions.getPositions() : identityPositions(page.getPositionCount());
        if (page.trySelectPositions(positions, selectedPositions.getOffset(), selectedPositions.size())) {
            selectedPositions = positionsRange(0, selectedPositions.size());
        }

        return WorkProcessor.create(new ProjectSelectedPositions(session, memoryContext, metrics, page, selectedPositions));
    }

    private int[] identityPositions(int positionCount)
    {
        if (identityPositions.length < positionCount) {
            // Doubled, as the first pages of a scan have a growing number of positions
            identityPositions = new int[max(positionCount, identityPositions.length * 2)];
            Arrays.setAll(identityPositions, index -> index);
        }
        return identityPositions;
    }

    private class ProjectSelectedPositions
            implements WorkProcessor.Process<Page>
    {
        private static final long INSTANCE_SIZE = instanceSize(ProjectSelectedPositions.class);

        private final ConnectorSession session;
        private final LocalMemoryContext memoryContext;
        private final PageProcessorMetrics metrics;

        private SourcePage page;
        private final Block[] previouslyComputedResults;
        private SelectedPositions selectedPositions;

        private ProjectSelectedPositions(
                ConnectorSession session,
                LocalMemoryContext memoryContext,
                PageProcessorMetrics metrics,
                SourcePage page,
                SelectedPositions selectedPositions)
        {
            checkArgument(!selectedPositions.isEmpty(), "selectedPositions is empty");

            this.session = session;
            this.metrics = metrics;
            this.page = page;
            this.memoryContext = memoryContext;
            this.selectedPositions = selectedPositions;
            this.previouslyComputedResults = new Block[projections.size()];
        }

        @Override
        public ProcessState<Page> process()
        {
            while (true) {
                if (selectedPositions.isEmpty()) {
                    return finished();
                }

                int batchSize = Math.min(selectedPositions.size(), projectBatchSize);
                ProcessBatchResult result = processBatch(batchSize);

                if (result.isPageTooLarge()) {
                    // the page buffer filled up, so halve the batch size and retry
                    verify(batchSize > 1);
                    projectBatchSize = projectBatchSize / 2;
                    continue;
                }

                verify(result.isSuccess());
                Page resultPage = result.getPage();
                if (!identityProjections) {
                    // output size is bounded by the input page, so no need to measure it or adapt the batch size
                    updateBatchSize(resultPage.getPositionCount(), resultPage.getSizeInBytes());
                }

                // remove batch from selectedPositions and previouslyComputedResults
                selectedPositions = selectedPositions.subRange(batchSize, selectedPositions.size());
                for (int i = 0; i < previouslyComputedResults.length; i++) {
                    if (previouslyComputedResults[i] != null && previouslyComputedResults[i].getPositionCount() > batchSize) {
                        previouslyComputedResults[i] = previouslyComputedResults[i].getRegion(batchSize, previouslyComputedResults[i].getPositionCount() - batchSize);
                    }
                    else {
                        previouslyComputedResults[i] = null;
                    }
                }

                if (!selectedPositions.isEmpty()) {
                    // there are still some positions to process therefore we need to retain page and account its memory
                    updateRetainedSize();
                }
                else {
                    page = null;
                    Arrays.fill(previouslyComputedResults, null);
                    memoryContext.setBytes(0);
                }

                return ofResult(resultPage);
            }
        }

        private void updateBatchSize(int positionCount, long pageSize)
        {
            // if we produced a large page, halve the batch size for the next call
            if (positionCount > 1 && pageSize > MAX_PAGE_SIZE_IN_BYTES) {
                projectBatchSize = projectBatchSize / 2;
            }

            // if we produced a small page, double the batch size for the next call
            if (pageSize < MIN_PAGE_SIZE_IN_BYTES && projectBatchSize < MAX_BATCH_SIZE) {
                projectBatchSize = projectBatchSize * 2;
            }
        }

        private void updateRetainedSize()
        {
            RetainedBytesByPartVisitor visitor = new RetainedBytesByPartVisitor();

            page.retainedBytesForEachPart(visitor);

            for (Block previouslyComputedResult : previouslyComputedResults) {
                if (previouslyComputedResult != null) {
                    previouslyComputedResult.retainedBytesForEachPart(visitor);
                }
            }

            long retainedSizeInBytes = INSTANCE_SIZE +
                    selectedPositions.getRetainedSizeInBytes() +
                    sizeOf(previouslyComputedResults) +
                    visitor.getRetainedSizeInBytes();

            memoryContext.setBytes(retainedSizeInBytes);
        }

        private static final class RetainedBytesByPartVisitor
                implements ObjLongConsumer<Object>
        {
            private final ReferenceCountMap referenceCountMap = new ReferenceCountMap();
            private final ReferenceCountMap blockReferenceCountMap = new ReferenceCountMap();
            private long retainedSizeInBytes;

            public long getRetainedSizeInBytes()
            {
                return retainedSizeInBytes;
            }

            @Override
            public void accept(Object object, long size)
            {
                if (object instanceof Block block) {
                    // walk each block on its first report; the walk reports the block itself, which is counted
                    int references = blockReferenceCountMap.incrementAndGet(block);
                    if (references == 1) {
                        block.retainedBytesForEachPart(this);
                    }
                    else if (references == 2) {
                        retainedSizeInBytes += size;
                    }
                    return;
                }
                // increment the size only when it is the first reference
                if (referenceCountMap.incrementAndGetWithExtraIdentity(object, size) == 1) {
                    retainedSizeInBytes += size;
                }
            }
        }

        private ProcessBatchResult processBatch(int batchSize)
        {
            Block[] blocks = new Block[projections.size()];

            long pageSize = 0;
            SelectedPositions positionsBatch = selectedPositions.subRange(0, batchSize);
            for (int i = 0; i < projections.size(); i++) {
                if (!identityProjections && positionsBatch.size() > 1 && pageSize > MAX_PAGE_SIZE_IN_BYTES) {
                    return ProcessBatchResult.processBatchTooLarge();
                }

                // if possible, use previouslyComputedResults produced in prior optimistic failure attempt
                PageProjection projection = projections.get(i);
                if (previouslyComputedResults[i] != null && previouslyComputedResults[i].getPositionCount() >= batchSize) {
                    blocks[i] = previouslyComputedResults[i].getRegion(0, batchSize);
                }
                else {
                    PageProjectionGroup group = projectionGroups.get(i);
                    // the results of the other projections in the group are used when their turn comes
                    if (group == null || !projectGroup(group, positionsBatch)) {
                        SourcePage inputChannelsSourcePage = projection.getInputChannels().getInputChannels(page);
                        long projectionStartNanos = System.nanoTime();
                        Block result = projection.project(session, inputChannelsSourcePage, positionsBatch);
                        metrics.recordProjectionTime(System.nanoTime() - projectionStartNanos);

                        previouslyComputedResults[i] = result;
                    }
                    blocks[i] = previouslyComputedResults[i];
                }

                if (!identityProjections) {
                    pageSize += blocks[i].getSizeInBytes();
                }
            }
            return ProcessBatchResult.processBatchSuccess(new Page(positionsBatch.size(), blocks));
        }

        /// Returns false if the projections of the group must be evaluated one at a time.
        private boolean projectGroup(PageProjectionGroup group, SelectedPositions positionsBatch)
        {
            SourcePage inputChannelsSourcePage = group.getInputChannels().getInputChannels(page);
            long projectionStartNanos = System.nanoTime();
            Optional<List<Block>> results = group.project(inputChannelsSourcePage, positionsBatch);
            metrics.recordProjectionTime(System.nanoTime() - projectionStartNanos);
            if (results.isEmpty()) {
                return false;
            }

            List<Block> blocks = results.orElseThrow();
            List<Integer> projectionIndexes = group.getProjectionIndexes();
            verify(blocks.size() == projectionIndexes.size(), "Projection group returned %s blocks for %s projections", blocks.size(), projectionIndexes.size());
            for (int i = 0; i < projectionIndexes.size(); i++) {
                previouslyComputedResults[projectionIndexes.get(i)] = blocks.get(i);
            }
            return true;
        }
    }

    @VisibleForTesting
    public List<PageProjection> getProjections()
    {
        return projections;
    }

    @NotThreadSafe
    private static class DictionarySourceIdFunction
            implements Function<DictionaryBlock, DictionaryId>
    {
        private final Map<DictionaryId, DictionaryId> dictionarySourceIds = new HashMap<>();

        @Override
        public DictionaryId apply(DictionaryBlock block)
        {
            return dictionarySourceIds.computeIfAbsent(block.getDictionarySourceId(), _ -> randomDictionaryId());
        }

        public void reset()
        {
            dictionarySourceIds.clear();
        }
    }

    private record ProcessBatchResult(ProcessBatchState state, Page page)
    {
        public boolean isPageTooLarge()
        {
            return state == ProcessBatchState.PAGE_TOO_LARGE;
        }

        public boolean isSuccess()
        {
            return state == ProcessBatchState.SUCCESS;
        }

        public Page getPage()
        {
            verify(state == ProcessBatchState.SUCCESS);
            return verifyNotNull(page);
        }

        public static ProcessBatchResult processBatchTooLarge()
        {
            return new ProcessBatchResult(ProcessBatchState.PAGE_TOO_LARGE, null);
        }

        public static ProcessBatchResult processBatchSuccess(Page page)
        {
            return new ProcessBatchResult(ProcessBatchState.SUCCESS, requireNonNull(page));
        }

        private enum ProcessBatchState
        {
            PAGE_TOO_LARGE,
            SUCCESS,
        }
    }
}
