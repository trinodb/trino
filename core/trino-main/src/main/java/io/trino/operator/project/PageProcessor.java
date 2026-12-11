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
import com.google.common.base.Ticker;
import io.trino.annotation.NotThreadSafe;
import io.trino.array.ReferenceCountMap;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DriverYieldSignal;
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
import jakarta.annotation.Nullable;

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
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.WorkProcessor.ProcessState.finished;
import static io.trino.operator.WorkProcessor.ProcessState.ofResult;
import static io.trino.operator.WorkProcessor.ProcessState.yielded;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.block.DictionaryId.randomDictionaryId;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

@NotThreadSafe
public class PageProcessor
{
    public static final int MAX_BATCH_SIZE = 8 * 1024;
    static final int MAX_PAGE_SIZE_IN_BYTES = 16 * 1024 * 1024;
    static final int MIN_PAGE_SIZE_IN_BYTES = 4 * 1024 * 1024;
    static final long MAX_BATCH_DURATION_NANOS = MILLISECONDS.toNanos(500);
    static final long MIN_BATCH_DURATION_NANOS = MILLISECONDS.toNanos(100);

    private final DictionarySourceIdFunction dictionarySourceIdFunction = new DictionarySourceIdFunction();
    private final Optional<FilterEvaluator> filterEvaluator;
    private final Optional<Supplier<FilterEvaluator>> dynamicFilterSupplier;
    private final List<PageProjection> projections;
    // identity projections return a subset of the input page and cannot expand output size
    private final boolean identityProjections;
    @Nullable
    private final Ticker ticker;

    private FilterEvaluator dynamicFilterEvaluator;
    private int projectBatchSize;

    public PageProcessor(Optional<FilterEvaluator> filterEvaluator, Optional<Supplier<FilterEvaluator>> dynamicFilterSupplier, List<? extends PageProjection> projections, OptionalInt initialBatchSize)
    {
        this(filterEvaluator, dynamicFilterSupplier, projections, initialBatchSize, Ticker.systemTicker());
    }

    @VisibleForTesting
    public PageProcessor(Optional<FilterEvaluator> filterEvaluator, Optional<Supplier<FilterEvaluator>> dynamicFilterSupplier, List<? extends PageProjection> projections, OptionalInt initialBatchSize, Ticker ticker)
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
        if (identityProjections) {
            this.projectBatchSize = MAX_BATCH_SIZE;
        }
        else {
            this.projectBatchSize = initialBatchSize.orElse(1);
        }
        requireNonNull(ticker, "ticker is null");
        this.ticker = ticker == Ticker.systemTicker() ? null : ticker;
    }

    @VisibleForTesting
    public PageProcessor(Optional<FilterEvaluator> filterEvaluator, List<? extends PageProjection> projections)
    {
        this(filterEvaluator, Optional.empty(), projections, OptionalInt.of(1), Ticker.systemTicker());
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
        return createWorkProcessor(session, memoryContext, metrics, null, page);
    }

    public WorkProcessor<Page> createWorkProcessor(
            ConnectorSession session,
            LocalMemoryContext memoryContext,
            PageProcessorMetrics metrics,
            @Nullable DriverYieldSignal yieldSignal,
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

        if (!isAllPositions(selectedPositions, page.getPositionCount())) {
            int[] positions;
            int positionsOffset;
            if (selectedPositions.isList()) {
                positions = selectedPositions.getPositions();
                positionsOffset = selectedPositions.getOffset();
            }
            else {
                positions = new int[selectedPositions.size()];
                positionsOffset = 0;
                for (int index = 0; index < positions.length; index++) {
                    positions[index] = selectedPositions.getOffset() + index;
                }
            }
            if (page.trySelectPositions(positions, positionsOffset, selectedPositions.size())) {
                selectedPositions = positionsRange(0, selectedPositions.size());
            }
        }

        return WorkProcessor.create(new ProjectSelectedPositions(session, memoryContext, metrics, yieldSignal, page, selectedPositions));
    }

    private static boolean isAllPositions(SelectedPositions selectedPositions, int positionCount)
    {
        return !selectedPositions.isList() && selectedPositions.getOffset() == 0 && selectedPositions.size() == positionCount;
    }

    private class ProjectSelectedPositions
            implements WorkProcessor.Process<Page>
    {
        private static final long INSTANCE_SIZE = instanceSize(ProjectSelectedPositions.class);

        private final ConnectorSession session;
        private final LocalMemoryContext memoryContext;
        private final PageProcessorMetrics metrics;
        @Nullable
        private final DriverYieldSignal yieldSignal;

        private SourcePage page;
        private final Block[] previouslyComputedResults;
        private SelectedPositions selectedPositions;
        private boolean firstBatch = true;
        private boolean lastProcessYielded;

        private ProjectSelectedPositions(
                ConnectorSession session,
                LocalMemoryContext memoryContext,
                PageProcessorMetrics metrics,
                @Nullable DriverYieldSignal yieldSignal,
                SourcePage page,
                SelectedPositions selectedPositions)
        {
            checkArgument(!selectedPositions.isEmpty(), "selectedPositions is empty");

            this.session = session;
            this.metrics = metrics;
            this.yieldSignal = yieldSignal;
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

                if (!firstBatch) {
                    if (yieldSignal != null && !lastProcessYielded && yieldSignal.isSet()) {
                        lastProcessYielded = true;
                        return yielded();
                    }
                    lastProcessYielded = false;
                }

                int batchSize = Math.min(selectedPositions.size(), projectBatchSize);
                ProcessBatchResult result = processBatch(batchSize);

                if (result.isPageTooLarge()) {
                    // the page buffer filled up, so halve the batch size and retry
                    verify(batchSize > 1);
                    projectBatchSize = projectBatchSize / 2;
                    continue;
                }

                firstBatch = false;
                verify(result.isSuccess());
                Page resultPage = result.getPage();
                if (!identityProjections) {
                    // output size is bounded by the input page, so no need to measure it or adapt the batch size
                    updateBatchSize(resultPage.getPositionCount(), resultPage.getSizeInBytes(), result.batchDurationNanos());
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

        private void updateBatchSize(int positionCount, long pageSize, long batchDurationNanos)
        {
            // if we produced a large page or the batch took too long, halve the batch size for the next call
            if (positionCount > 1 && (pageSize > MAX_PAGE_SIZE_IN_BYTES || batchDurationNanos > MAX_BATCH_DURATION_NANOS)) {
                projectBatchSize = projectBatchSize / 2;
            }

            // if we produced a small page quickly, double the batch size for the next call
            if (pageSize < MIN_PAGE_SIZE_IN_BYTES && batchDurationNanos < MIN_BATCH_DURATION_NANOS && projectBatchSize < MAX_BATCH_SIZE) {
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
            private long retainedSizeInBytes;

            public long getRetainedSizeInBytes()
            {
                return retainedSizeInBytes;
            }

            @Override
            public void accept(Object object, long size)
            {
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
            long batchDurationNanos = 0;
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
                    SourcePage inputChannelsSourcePage = projection.getInputChannels().getInputChannels(page);
                    long projectionStartNanos = readTicker();
                    Block result = projection.project(session, inputChannelsSourcePage, positionsBatch);
                    long projectionDurationNanos = readTicker() - projectionStartNanos;
                    metrics.recordProjectionTime(projectionDurationNanos);
                    batchDurationNanos += projectionDurationNanos;

                    previouslyComputedResults[i] = result;
                    blocks[i] = previouslyComputedResults[i];
                }

                if (!identityProjections) {
                    pageSize += blocks[i].getSizeInBytes();
                }
            }
            return ProcessBatchResult.processBatchSuccess(new Page(positionsBatch.size(), blocks), batchDurationNanos);
        }
    }

    private long readTicker()
    {
        if (ticker == null) {
            return System.nanoTime();
        }
        return ticker.read();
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

    private record ProcessBatchResult(ProcessBatchState state, Page page, long batchDurationNanos)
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

        @Override
        public long batchDurationNanos()
        {
            verify(state == ProcessBatchState.SUCCESS);
            return batchDurationNanos;
        }

        public static ProcessBatchResult processBatchTooLarge()
        {
            return new ProcessBatchResult(ProcessBatchState.PAGE_TOO_LARGE, null, 0);
        }

        public static ProcessBatchResult processBatchSuccess(Page page, long batchDurationNanos)
        {
            return new ProcessBatchResult(ProcessBatchState.SUCCESS, requireNonNull(page), batchDurationNanos);
        }

        private enum ProcessBatchState
        {
            PAGE_TOO_LARGE,
            SUCCESS,
        }
    }
}
