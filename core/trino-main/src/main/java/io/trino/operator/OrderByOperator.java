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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.spi.Page;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spiller.Spiller;
import io.trino.spiller.SpillerFactory;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.base.Verify.verifyNotNull;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterators.transform;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.MoreFutures.asVoid;
import static io.airlift.concurrent.MoreFutures.checkSuccess;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.util.MergeSortedPages.mergeSortedPages;
import static java.util.Objects.requireNonNull;

public class OrderByOperator
        implements Operator
{
    public static class OrderByOperatorFactory
            implements OperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final List<Type> sourceTypes;
        private final List<Integer> outputChannels;
        private final int expectedPositions;
        private final List<Integer> sortChannels;
        private final List<SortOrder> sortOrder;
        private final PagesIndex.Factory pagesIndexFactory;
        private final boolean spillEnabled;
        private final Optional<SpillerFactory> spillerFactory;
        private final OrderingCompiler orderingCompiler;
        // null when the rows are sorted with a pages index
        @Nullable
        private final FlatSortPlan flatSort;

        private boolean closed;

        public OrderByOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                List<? extends Type> sourceTypes,
                List<Integer> outputChannels,
                int expectedPositions,
                List<Integer> sortChannels,
                List<SortOrder> sortOrder,
                PagesIndex.Factory pagesIndexFactory,
                boolean spillEnabled,
                Optional<SpillerFactory> spillerFactory,
                OrderingCompiler orderingCompiler,
                boolean flatSortBufferEnabled,
                FlatSortCodecCompiler flatSortCodecCompiler)
        {
            this(operatorId,
                    planNodeId,
                    sourceTypes,
                    outputChannels,
                    expectedPositions,
                    sortChannels,
                    sortOrder,
                    pagesIndexFactory,
                    spillEnabled,
                    spillerFactory,
                    orderingCompiler,
                    planFlatSort(flatSortBufferEnabled, flatSortCodecCompiler, sourceTypes, outputChannels, sortChannels, sortOrder));
        }

        private OrderByOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                List<? extends Type> sourceTypes,
                List<Integer> outputChannels,
                int expectedPositions,
                List<Integer> sortChannels,
                List<SortOrder> sortOrder,
                PagesIndex.Factory pagesIndexFactory,
                boolean spillEnabled,
                Optional<SpillerFactory> spillerFactory,
                OrderingCompiler orderingCompiler,
                @Nullable FlatSortPlan flatSort)
        {
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.sourceTypes = ImmutableList.copyOf(requireNonNull(sourceTypes, "sourceTypes is null"));
            this.outputChannels = requireNonNull(outputChannels, "outputChannels is null");
            this.expectedPositions = expectedPositions;
            this.sortChannels = ImmutableList.copyOf(requireNonNull(sortChannels, "sortChannels is null"));
            this.sortOrder = ImmutableList.copyOf(requireNonNull(sortOrder, "sortOrder is null"));

            this.pagesIndexFactory = requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
            this.spillEnabled = spillEnabled;
            this.spillerFactory = requireNonNull(spillerFactory, "spillerFactory is null");
            this.orderingCompiler = requireNonNull(orderingCompiler, "orderingCompiler is null");
            this.flatSort = flatSort;
            checkArgument(!spillEnabled || spillerFactory.isPresent(), "Spiller Factory is not present when spill is enabled");
        }

        /**
         * The flat sort of the rows, or null when it is disabled or does not support the sort specification.
         */
        @Nullable
        private static FlatSortPlan planFlatSort(
                boolean flatSortBufferEnabled,
                FlatSortCodecCompiler flatSortCodecCompiler,
                List<? extends Type> sourceTypes,
                List<Integer> outputChannels,
                List<Integer> sortChannels,
                List<SortOrder> sortOrder)
        {
            if (!flatSortBufferEnabled) {
                return null;
            }
            // the buffer keeps only the output and sort channels
            List<Integer> inputChannels = ImmutableSet.<Integer>builder()
                    .addAll(outputChannels)
                    .addAll(sortChannels)
                    .build()
                    .asList();
            List<Type> types = inputChannels.stream()
                    .<Type>map(sourceTypes::get)
                    .collect(toImmutableList());
            List<Integer> bufferSortChannels = sortChannels.stream()
                    .map(inputChannels::indexOf)
                    .collect(toImmutableList());
            List<Integer> bufferOutputChannels = outputChannels.stream()
                    .map(inputChannels::indexOf)
                    .collect(toImmutableList());
            return flatSortCodecCompiler.compile(types, bufferSortChannels, sortOrder)
                    .map(compiledSort -> new FlatSortPlan(compiledSort, inputChannels, bufferSortChannels, bufferOutputChannels))
                    .orElse(null);
        }

        @Override
        public Operator createOperator(DriverContext driverContext)
        {
            checkState(!closed, "Factory is already closed");

            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, OrderByOperator.class.getSimpleName());
            return new OrderByOperator(
                    operatorContext,
                    sourceTypes,
                    outputChannels,
                    expectedPositions,
                    sortChannels,
                    sortOrder,
                    pagesIndexFactory,
                    spillEnabled,
                    spillerFactory,
                    orderingCompiler,
                    flatSort);
        }

        @Override
        public void noMoreOperators()
        {
            closed = true;
        }

        @Override
        public OperatorFactory duplicate()
        {
            return new OrderByOperatorFactory(
                    operatorId,
                    planNodeId,
                    sourceTypes,
                    outputChannels,
                    expectedPositions,
                    sortChannels,
                    sortOrder,
                    pagesIndexFactory,
                    spillEnabled,
                    spillerFactory,
                    orderingCompiler,
                    flatSort);
        }
    }

    /**
     * A sort of the rows with a {@link FlatSortBuffer}, which keeps only the {@code inputChannels} of the source pages:
     * the output channels, then the sort channels that are not output. Its rows have the types of the compiled sort's
     * row layout, and {@code sortChannels} and {@code outputChannels} are channels of those rows.
     */
    record FlatSortPlan(CompiledSort compiledSort, List<Integer> inputChannels, List<Integer> sortChannels, List<Integer> outputChannels)
    {
        FlatSortPlan
        {
            requireNonNull(compiledSort, "compiledSort is null");
            inputChannels = ImmutableList.copyOf(inputChannels);
            sortChannels = ImmutableList.copyOf(sortChannels);
            outputChannels = ImmutableList.copyOf(outputChannels);
        }
    }

    private enum State
    {
        NEEDS_INPUT,
        HAS_OUTPUT,
        FINISHED,
    }

    private final OperatorContext operatorContext;
    private final LocalMemoryContext revocableMemoryContext;
    private final LocalMemoryContext localUserMemoryContext;

    // the flat sort buffer keeps only the sort and output channels, so its sorted, spilled and merged pages
    // hold just those; the pages index keeps every source channel
    private final List<Type> bufferTypes;
    private final List<Integer> sortChannels;
    private final List<SortOrder> sortOrder;
    private final int[] outputChannels;

    // the pages index is used when there is no flat sort
    @Nullable
    private final PagesIndex pageIndex;
    @Nullable
    private final PagesIndexOrdering pagesIndexOrdering;

    // used only with a flat sort
    @Nullable
    private final FlatSortPlan flatSort;
    @Nullable
    private final int[] flatSortInputChannels;
    @Nullable
    private FlatSortBuffer flatSortBuffer;

    private final boolean spillEnabled;
    private final Optional<SpillerFactory> spillerFactory;
    private final OrderingCompiler orderingCompiler;

    private Optional<Spiller> spiller = Optional.empty();
    private ListenableFuture<Void> spillInProgress = immediateVoidFuture();
    private Optional<Runnable> finishMemoryRevoke = Optional.empty();

    private Iterator<Optional<Page>> sortedPages;

    private State state = State.NEEDS_INPUT;

    OrderByOperator(
            OperatorContext operatorContext,
            List<Type> sourceTypes,
            List<Integer> outputChannels,
            int expectedPositions,
            List<Integer> sortChannels,
            List<SortOrder> sortOrder,
            PagesIndex.Factory pagesIndexFactory,
            boolean spillEnabled,
            Optional<SpillerFactory> spillerFactory,
            OrderingCompiler orderingCompiler,
            @Nullable FlatSortPlan flatSort)
    {
        requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");

        this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        this.sortOrder = ImmutableList.copyOf(requireNonNull(sortOrder, "sortOrder is null"));
        this.localUserMemoryContext = operatorContext.localUserMemoryContext();
        this.revocableMemoryContext = operatorContext.localRevocableMemoryContext();

        this.flatSort = flatSort;
        if (flatSort != null) {
            this.bufferTypes = flatSort.compiledSort().rowLayout().types();
            this.sortChannels = flatSort.sortChannels();
            this.outputChannels = Ints.toArray(flatSort.outputChannels());
            this.pageIndex = null;
            this.pagesIndexOrdering = null;
            this.flatSortInputChannels = Ints.toArray(flatSort.inputChannels());
            this.flatSortBuffer = new FlatSortBuffer(flatSort.compiledSort());
        }
        else {
            this.bufferTypes = ImmutableList.copyOf(requireNonNull(sourceTypes, "sourceTypes is null"));
            this.sortChannels = ImmutableList.copyOf(requireNonNull(sortChannels, "sortChannels is null"));
            this.outputChannels = Ints.toArray(requireNonNull(outputChannels, "outputChannels is null"));
            this.pageIndex = pagesIndexFactory.newPagesIndex(sourceTypes, expectedPositions);
            this.pagesIndexOrdering = pageIndex.createPagesIndexComparator(this.sortChannels, this.sortOrder);
            this.flatSortInputChannels = null;
            this.flatSortBuffer = null;
        }
        this.spillEnabled = spillEnabled;
        this.spillerFactory = requireNonNull(spillerFactory, "spillerFactory is null");
        this.orderingCompiler = requireNonNull(orderingCompiler, "orderingCompiler is null");
        checkArgument(!spillEnabled || spillerFactory.isPresent(), "Spiller Factory is not present when spill is enabled");
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public void finish()
    {
        if (!spillInProgress.isDone()) {
            return;
        }
        checkSuccess(spillInProgress, "spilling failed");
        if (finishMemoryRevoke.isPresent()) {
            return;
        }

        if (state == State.NEEDS_INPUT) {
            state = State.HAS_OUTPUT;

            // Convert revocable memory to user memory as sortedPages holds on to memory so we no longer can revoke.
            long reservedScratchBytes = 0;
            if (revocableMemoryContext.getBytes() > 0) {
                long currentRevocableBytes = revocableMemoryContext.getBytes();
                // the flat sort cannot sort in less working memory, so it is reserved with the rows, and the rows
                // are spilled when it does not fit
                long scratchBytes = usesFlatSortBuffer() ? flatSortBuffer.maxSortScratchBytes() : 0;
                revocableMemoryContext.setBytes(0);
                if (localUserMemoryContext.trySetBytes(localUserMemoryContext.getBytes() + currentRevocableBytes + scratchBytes)) {
                    reservedScratchBytes = scratchBytes;
                }
                else {
                    // TODO: this might fail (even though we have just released memory), but we don't
                    // have a proper way to atomically convert memory reservations
                    revocableMemoryContext.setBytes(currentRevocableBytes);
                    // spill since revocable memory could not be converted to user memory immediately
                    // TODO: this should be asynchronous
                    getFutureValue(spillToDisk());
                    finishMemoryRevoke.orElseThrow().run();
                    finishMemoryRevoke = Optional.empty();
                }
            }

            LocalMemoryContext scratchMemoryContext = localUserMemoryContext;
            if (reservedScratchBytes > 0) {
                // the reservation holds the sort's working memory, so the sort charges it to a context of its own
                scratchMemoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext(OrderByOperator.class.getSimpleName());
            }
            Iterator<Page> sortedMemoryPages;
            try {
                sortedMemoryPages = sortBuffer(scratchMemoryContext);
            }
            finally {
                localUserMemoryContext.addBytes(-reservedScratchBytes);
            }

            List<WorkProcessor<Page>> spilledPages = getSpilledPages();
            if (spilledPages.isEmpty()) {
                sortedPages = transform(sortedMemoryPages, Optional::of);
            }
            else {
                sortedPages = mergeSpilledAndMemoryPages(spilledPages, sortedMemoryPages).yieldingIterator();
            }
        }
    }

    @Override
    public boolean isFinished()
    {
        return state == State.FINISHED;
    }

    @Override
    public boolean needsInput()
    {
        return state == State.NEEDS_INPUT;
    }

    @Override
    public void addInput(Page page)
    {
        checkState(state == State.NEEDS_INPUT, "Operator is already finishing");
        requireNonNull(page, "page is null");
        checkSuccess(spillInProgress, "spilling failed");

        if (usesFlatSortBuffer()) {
            // the buffer copies the rows, so the page is not retained
            flatSortBuffer.addPage(page.getColumns(flatSortInputChannels));
        }
        else {
            // TODO: remove when retained memory accounting for pages does not
            // count shared data structures multiple times
            page.compact();
            pageIndex.addPage(page);
        }
        updateMemoryUsage();
    }

    @Override
    public Page getOutput()
    {
        checkSuccess(spillInProgress, "spilling failed");
        if (state != State.HAS_OUTPUT) {
            return null;
        }

        verifyNotNull(sortedPages, "sortedPages is null");
        if (!sortedPages.hasNext()) {
            state = State.FINISHED;
            if (usesFlatSortBuffer()) {
                // the output pages are copies, so the sorted rows are no longer needed
                flatSortBuffer.release();
                localUserMemoryContext.setBytes(0);
            }
            return null;
        }

        Optional<Page> next = sortedPages.next();
        if (next.isEmpty()) {
            return null;
        }
        Page nextPage = next.get();
        return nextPage.getColumns(outputChannels);
    }

    @Override
    public ListenableFuture<Void> startMemoryRevoke()
    {
        verify(state == State.NEEDS_INPUT || revocableMemoryContext.getBytes() == 0, "Cannot spill in state: %s", state);
        return spillToDisk();
    }

    private ListenableFuture<Void> spillToDisk()
    {
        checkSuccess(spillInProgress, "spilling failed");

        if (revocableMemoryContext.getBytes() == 0) {
            verify(bufferPositionCount() == 0 || state == State.HAS_OUTPUT);
            finishMemoryRevoke = Optional.of(() -> {});
            return immediateVoidFuture();
        }

        // TODO try pageIndex.compact(); before spilling, as in HashBuilderOperator.startMemoryRevoke()

        if (spiller.isEmpty()) {
            spiller = Optional.of(spillerFactory.get().create(
                    bufferTypes,
                    operatorContext.getSpillContext(),
                    operatorContext.newAggregateUserMemoryContext()));
        }

        // a revoke can run close to the user memory limit, which does not cover revocable memory, so the flat sort
        // charges its working memory there; the pages index cannot, as revocable memory does not support its
        // trySetBytes reservation, but it falls back to a slower sort when user memory is short
        LocalMemoryContext scratchMemoryContext = localUserMemoryContext;
        if (usesFlatSortBuffer()) {
            scratchMemoryContext = revocableMemoryContext;
        }
        spillInProgress = asVoid(spiller.get().spill(sortBuffer(scratchMemoryContext)));
        finishMemoryRevoke = Optional.of(() -> {
            clearBuffer();
            updateMemoryUsage();
        });

        return spillInProgress;
    }

    @Override
    public void finishMemoryRevoke()
    {
        finishMemoryRevoke.orElseThrow().run();
        finishMemoryRevoke = Optional.empty();
    }

    private List<WorkProcessor<Page>> getSpilledPages()
    {
        if (spiller.isEmpty()) {
            return ImmutableList.of();
        }

        return spiller.get().getSpills().stream()
                .map(WorkProcessor::fromIterator)
                .collect(toImmutableList());
    }

    private WorkProcessor<Page> mergeSpilledAndMemoryPages(List<WorkProcessor<Page>> spilledPages, Iterator<Page> sortedMemoryPages)
    {
        List<WorkProcessor<Page>> sortedStreams = ImmutableList.<WorkProcessor<Page>>builder()
                .addAll(spilledPages)
                .add(WorkProcessor.fromIterator(sortedMemoryPages))
                .build();

        List<Type> sortTypes = sortChannels.stream()
                .map(bufferTypes::get)
                .collect(toImmutableList());

        return mergeSortedPages(
                sortedStreams,
                orderingCompiler.compilePageWithPositionComparator(sortTypes, sortChannels, sortOrder),
                bufferTypes,
                OptionalLong.empty(),
                operatorContext.aggregateUserMemoryContext(),
                operatorContext.getDriverContext().getYieldSignal());
    }

    /**
     * Sorts the buffered rows, holding the sort's working memory in {@code scratchMemoryContext} while it sorts.
     */
    private Iterator<Page> sortBuffer(LocalMemoryContext scratchMemoryContext)
    {
        if (usesFlatSortBuffer()) {
            // as PagesIndexOrdering does for its sort key prefixes, the sort charges its working memory on top of what
            // the operator reports; it has no slower path that needs less memory, so the charge is not optional
            // TODO: add a sort that needs less working memory, so a query without spill that runs near its memory limit
            //  completes, as it does with PagesIndex
            flatSortBuffer.sort(scratchMemoryContext);
            return flatSortBuffer.sortedPages();
        }
        pageIndex.sort(pagesIndexOrdering, scratchMemoryContext);
        return pageIndex.getSortedPages();
    }

    private void clearBuffer()
    {
        if (usesFlatSortBuffer()) {
            // a sorted buffer cannot take more rows
            flatSortBuffer.release();
            flatSortBuffer = new FlatSortBuffer(flatSort.compiledSort());
        }
        else {
            pageIndex.clear();
        }
    }

    private int bufferPositionCount()
    {
        if (usesFlatSortBuffer()) {
            return flatSortBuffer.positionCount();
        }
        return pageIndex.getPositionCount();
    }

    private long bufferSizeInBytes()
    {
        if (usesFlatSortBuffer()) {
            return flatSortBuffer.retainedSizeInBytes();
        }
        return pageIndex.getEstimatedSize().toBytes();
    }

    private void updateMemoryUsage()
    {
        if (spillEnabled && state == State.NEEDS_INPUT) {
            if (bufferPositionCount() == 0) {
                localUserMemoryContext.setBytes(bufferSizeInBytes());
                revocableMemoryContext.setBytes(0L);
            }
            else {
                localUserMemoryContext.setBytes(0);
                revocableMemoryContext.setBytes(bufferSizeInBytes());
            }
        }
        else {
            revocableMemoryContext.setBytes(0);
            if (usesFlatSortBuffer()) {
                // the buffer holds no pages, so there is nothing to compact
                localUserMemoryContext.setBytes(bufferSizeInBytes());
            }
            else if (!localUserMemoryContext.trySetBytes(pageIndex.getEstimatedSize().toBytes())) {
                pageIndex.compact();
                localUserMemoryContext.setBytes(pageIndex.getEstimatedSize().toBytes());
            }
        }
    }

    @Override
    public void close()
    {
        if (usesFlatSortBuffer()) {
            flatSortBuffer.release();
        }
        else {
            pageIndex.clear();
        }
        sortedPages = null;
        spiller.ifPresent(Spiller::close);
    }

    @VisibleForTesting
    boolean usesFlatSortBuffer()
    {
        return flatSort != null;
    }
}
