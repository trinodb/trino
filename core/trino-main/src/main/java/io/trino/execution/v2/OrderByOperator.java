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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SortedRunMerger;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.FlatSortBuffer;
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexOrdering;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.execution.v2.IndexedPages.compactExcessSlack;
import static io.trino.execution.v2.IndexedPages.sharedLeafBytes;
import static io.trino.execution.v2.spill.SortedRunMerger.bytesPerReader;
import static io.trino.execution.v2.spill.SortedRunMerger.bytesPerWriter;
import static io.trino.execution.v2.spill.SortedRunMerger.finalFanIn;
import static io.trino.execution.v2.spill.SortedRunMerger.finalMergeBytes;
import static io.trino.execution.v2.spill.SortedRunMerger.minPassBytes;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.util.Objects.requireNonNull;

/// Sorts its input in memory: in a flat sort buffer, or in a pages index when
/// the buffer's code cannot be generated. When the query spills at its budget
/// and the rows do not fit, or the budget asks for memory back, the sorted
/// rows become a run in spill storage and the sort continues with no rows in
/// memory. At the end the runs and what remains in memory merge into one
/// sorted stream.
///
/// The flat sort's working memory has no smaller fallback, so the storage
/// charge holds it. Where the query spills, it is charged as the rows arrive,
/// so a reclaim sorts without growing the query's memory, and a page that
/// leaves no room for the sort becomes a run whose shortfall is charged during
/// that spill. Otherwise it is charged when the final sort starts, which waits
/// for memory or fails at the limit.
public final class OrderByOperator
        implements Operator
{
    // A run write funds the sorted page being built and the writer's buffers, next to its page serde's.
    private static final long MIN_SPILL_BYTES = DEFAULT_MAX_PAGE_SIZE_IN_BYTES + 128L * 1024;
    private static final long PREFERRED_SPILL_BYTES = DEFAULT_MAX_PAGE_SIZE_IN_BYTES + 2L * 1024 * 1024;
    // A delivered output page keeps its builder's spare capacity, up to half
    // again its size, so the drain leaves room for two pages.
    private static final long OUTPUT_BYTES = 2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
    // The flat sort buffer's own row cap. The buffer, like a pages index, holds fewer rows than this.
    private static final long MAX_BUFFER_ROWS = 2_000_000_000L;
    // With fewer rows, the buffer's fixed first allocations dominate its bytes per row
    private static final int MIN_ESTIMATE_ROWS = 1024;

    /// Where a sort writes its runs, the comparator that merges them, and
    /// the most runs one merge pass reads.
    public record SpillPlan(SpillStorage storage, Supplier<PageWithPositionComparator> comparator, int maxMergeFanIn)
    {
        public SpillPlan
        {
            requireNonNull(storage, "storage is null");
            requireNonNull(comparator, "comparator is null");
            checkArgument(maxMergeFanIn >= 2, "maxMergeFanIn must be at least 2: %s", maxMergeFanIn);
        }
    }

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> types,
            PagesIndexOrdering ordering,
            PagesIndex.Factory pagesIndexFactory,
            Optional<SpillPlan> spill)
    {
        List<Type> sourceTypes = ImmutableList.copyOf(types);
        requireNonNull(ordering, "ordering is null");
        requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
        requireNonNull(spill, "spill is null");
        Supplier<PagesIndex> indexFactory = () -> pagesIndexFactory.newPagesIndex(sourceTypes, 10_000);
        AtomicInteger liveOperators = new AtomicInteger();
        return new OperatorFactory(operatorId, planNodeId, OrderByOperator.class.getSimpleName(), context -> new OrderByOperator(context, sourceTypes, null, ordering, indexFactory, spill, liveOperators));
    }

    /// Sorts every input channel in a flat sort buffer.
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> types,
            CompiledSort compiledSort,
            Optional<SpillPlan> spill)
    {
        List<Type> sourceTypes = ImmutableList.copyOf(types);
        requireNonNull(compiledSort, "compiledSort is null");
        requireNonNull(spill, "spill is null");
        AtomicInteger liveOperators = new AtomicInteger();
        return new OperatorFactory(operatorId, planNodeId, OrderByOperator.class.getSimpleName(), context -> new OrderByOperator(context, sourceTypes, compiledSort, null, null, spill, liveOperators));
    }

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation storage;
    private final List<Type> types;
    // Exactly one of compiledSort and ordering is present
    @Nullable
    private final CompiledSort compiledSort;
    @Nullable
    private final PagesIndexOrdering ordering;
    @Nullable
    private final Supplier<PagesIndex> indexFactory;
    private final int[] channels;
    // Absent unless this query spills at its budget and headroom funds a merge pass
    @Nullable
    private final SpillPlan spill;
    // Operators of this factory that have started and not yet closed
    private final AtomicInteger liveOperators;

    // Holds at least one row
    @Nullable
    private FlatSortBuffer buffer;
    @Nullable
    private PagesIndex index;
    private long sharedLeafOverlap;

    private final List<SpillRunHandle> runs = new ArrayList<>();
    private final SpillRunMetrics metrics = new SpillRunMetrics();
    @Nullable
    private SortedRunMerger merger;
    @Nullable
    private OperatorMemory.Allocation mergeBuffers;
    // Read by the query budget on any thread; maintained on the driver thread
    private volatile long reclaimable;
    // A reclaim frees nothing while the rows are spilling or draining
    private boolean spilling;
    private boolean finishing;
    private boolean closed;

    private OrderByOperator(
            ExecutionContext context,
            List<Type> types,
            @Nullable CompiledSort compiledSort,
            @Nullable PagesIndexOrdering ordering,
            @Nullable Supplier<PagesIndex> indexFactory,
            Optional<SpillPlan> spill,
            AtomicInteger liveOperators)
    {
        this.context = context;
        memory = OperatorMemory.create(context);
        storage = memory.allocate("OrderBy");
        this.types = types;
        this.compiledSort = compiledSort;
        this.ordering = ordering;
        this.indexFactory = indexFactory;
        channels = IntStream.range(0, types.size()).toArray();
        // Otherwise a reservation past the budget waits or fails, as without spill storage.
        this.spill = spill
                .filter(plan -> !context.spillRuntime().failAtBudget() && memory.maxHeadroomTicketBytes() >= minPassBytes(plan.storage()))
                .orElse(null);
        if (this.spill != null) {
            memory.registerOwner(new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return reclaimable;
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    if (spilling || finishing || !hasRows()) {
                        return 0;
                    }
                    return spillRows(true);
                }
            });
        }
        this.liveOperators = liveOperators;
        liveOperators.incrementAndGet();
    }

    @Override
    public long inputDemand(long downstream)
    {
        // Even the last input row can sort before every earlier row.
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        Page stable = input.stablePage();
        if (compiledSort != null) {
            // The buffer copies the rows, so a borrowed batch is read in place and never retained.
            addToBuffer(stable != null ? stable : new Page(input.positionCount(), input.blocks(channels)));
            return true;
        }
        if (index == null) {
            index = indexFactory.get();
        }

        if (stable != null) {
            index.addPage(compactExcessSlack(stable));
            chargeIndex();
            return true;
        }

        // A reclaim can spill the index while the copy waits for memory, so
        // measure the index again at every step of the copy.
        Batch.CopiedPage copied = input.retainFinal(bytes -> storage.setAndWait(addExact(retainedBytes(), bytes)));
        if (index == null) {
            index = indexFactory.get();
        }
        Page page = copied.page();
        index.addPage(page);
        sharedLeafOverlap = addExact(sharedLeafOverlap, sharedLeafBytes(index, page, copied.retainedBytes()));
        chargeIndex();
        return true;
    }

    // Charge the index after it grew. Where the query spills at its budget,
    // an index the budget refuses becomes a run; otherwise the charge waits
    // for memory or fails at the budget.
    private void chargeIndex()
    {
        long bytes = retainedBytes();
        if (bytes <= storage.bytes()) {
            storage.set(bytes);
            context.waitForMemory();
        }
        else if (!storage.tryReserve(bytes)) {
            if (spill == null) {
                storage.reserve(bytes);
            }
            else {
                spillRows(false);
            }
        }
        if (spill != null) {
            reclaimable = index == null || index.getPositionCount() == 0 ? 0 : retainedBytes();
        }
    }

    private void addToBuffer(Page page)
    {
        if (spill != null && buffer != null && buffer.positionCount() > 0) {
            // A buffer the page may not fit next to becomes a run first, while the storage charge
            // still holds its sort's working memory. The page's bytes are estimated from the bytes
            // per row already buffered, because the buffer grows in slabs and chunks. A buffer that
            // holds few rows has no such rate yet, and a page past its own size spills once added.
            int rows = page.getPositionCount();
            int bufferedRows = buffer.positionCount();
            long bufferedBytes = bufferBytes();
            long incomingBytes = page.getSizeInBytes();
            if (bufferedRows >= MIN_ESTIMATE_ROWS) {
                incomingBytes = max(multiplyExact(bufferedBytes / bufferedRows, rows), incomingBytes);
            }
            if (bufferedRows + (long) rows >= MAX_BUFFER_ROWS || !storage.tryReserve(addExact(bufferedBytes, incomingBytes))) {
                spillRows(false);
            }
        }
        if (buffer == null) {
            buffer = new FlatSortBuffer(compiledSort);
        }
        buffer.addPage(page);
        if (spill == null) {
            // The rows are charged as they arrive, and the sort's working memory once the sort starts.
            storage.reserve(buffer.retainedSizeInBytes());
            return;
        }
        long bytes = bufferBytes();
        if (bytes <= storage.bytes()) {
            storage.set(bytes);
            reclaimable = bytes;
            context.waitForMemory();
        }
        else if (storage.tryReserve(bytes)) {
            reclaimable = bytes;
        }
        else {
            // The page outgrew its estimate, or alone does not fit. The rows become a run now,
            // and the spill charges the working memory its sort needs.
            spillRows(false);
        }
    }

    // The rows of the flat sort buffer and the working memory of its sort
    private long bufferBytes()
    {
        return addExact(buffer.retainedSizeInBytes(), buffer.maxSortScratchBytes());
    }

    private boolean hasRows()
    {
        return buffer != null || (index != null && index.getPositionCount() > 0);
    }

    private long retainedBytes()
    {
        if (buffer != null) {
            return buffer.retainedSizeInBytes();
        }
        return index == null ? 0 : index.getEstimatedSize().toBytes() - sharedLeafOverlap;
    }

    // The flat sort takes its working memory from the storage charge, which already holds it, so
    // the sort neither grows the query's memory nor waits for it. A pages index sorts with query
    // memory for its key prefixes when it can get it.
    private void sortRows()
    {
        if (buffer == null) {
            index.sort(ordering, context.localMemoryContext());
            return;
        }
        long scratchBytes = buffer.maxSortScratchBytes();
        long chargedScratchBytes = storage.bytes() - buffer.retainedSizeInBytes();
        verify(chargedScratchBytes >= scratchBytes, "Storage charge funds %s bytes of sort working memory, less than the %s bytes the sort may take", chargedScratchBytes, scratchBytes);
        buffer.sort(new FundedScratch(scratchBytes));
    }

    // Sort the rows to deliver them, and release the flat sort's working memory before the first page.
    private void sortForOutput()
    {
        sortRows();
        if (buffer != null) {
            storage.set(buffer.retainedSizeInBytes());
        }
    }

    private Iterator<Page> sortedPages()
    {
        if (buffer != null) {
            return buffer.sortedPages();
        }
        return index.getSortedPages();
    }

    private void releaseRows()
    {
        if (buffer != null) {
            buffer.release();
            buffer = null;
        }
        index = null;
        sharedLeafOverlap = 0;
    }

    // Sort the rows, write them as a run and drop them, returning the charge released.
    private long spillRows(boolean reclaim)
    {
        verify(spill != null && hasRows(), "Nothing to spill");
        spilling = true;
        try {
            return memory.spill(() -> {
                reclaimable = 0;
                // The flat sort's working memory is charged under the spill mark, before any
                // headroom ticket is held.
                if (buffer != null) {
                    long bytes = bufferBytes();
                    if (storage.bytes() < bytes) {
                        storage.set(bytes);
                    }
                }
                long startNanos = System.nanoTime();
                // A pages index sort may reserve query memory for key prefixes, which a driver holding headroom cannot.
                sortRows();
                writeRun(startNanos);
                if (reclaim) {
                    metrics.recordReclaim(context.control().reclaimPriority());
                }
                context.setLatestMetrics(metrics.getMetrics());
                return dropRows();
            });
        }
        finally {
            spilling = false;
        }
    }

    // Until the run is sealed the rows stay intact, so an unwind aborts
    // only the partial run.
    private void writeRun(long startNanos)
    {
        long serdeBytes = spill.storage().writerSerdeBufferBytes(DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        try (MaintenanceHeadroom.Ticket ticket = memory.acquireHeadroom(MIN_SPILL_BYTES + serdeBytes, PREFERRED_SPILL_BYTES + serdeBytes);
                SpillRunWriter writer = spill.storage().createRun(types, ticket.bytes() - DEFAULT_MAX_PAGE_SIZE_IN_BYTES - serdeBytes, context)) {
            // The ticket also funds the sorted page being built.
            Iterator<Page> pages = sortedPages();
            while (pages.hasNext()) {
                writer.append(pages.next());
                context.checkpoint();
            }
            SpillRunHandle run = writer.seal();
            runs.add(run);
            metrics.recordSpillSince(startNanos, run);
        }
    }

    // Drop the rows, keeping the charge of an input copy still in progress.
    private long dropRows()
    {
        long before = storage.bytes();
        // The buffer copied each page when it was added, so no input copy is in progress.
        long remaining = buffer != null ? 0 : max(0, before - retainedBytes());
        releaseRows();
        if (remaining == 0) {
            storage.release();
        }
        else {
            storage.set(remaining);
        }
        return before - remaining;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        if (spill != null && runs.isEmpty() && hasRows() && !tryReserveOutputPage()) {
            // Nothing can reclaim the rows while they drain, so an output page past
            // this driver's share, or one the budget cannot fund next to them, would
            // starve the consumers downstream, fail at the hard cap, or park at a
            // budget of zero. The rows become a run that streams back instead.
            spillRows(false);
        }
        finishing = true;
        if (spill != null) {
            reclaimable = 0;
        }
        if (!runs.isEmpty()) {
            mergeRuns(output);
            return;
        }
        if (!hasRows()) {
            return;
        }
        try {
            if (spill == null && buffer != null) {
                // Wait for the sort's working memory, or fail at the limit.
                storage.reserve(bufferBytes());
            }
            sortForOutput();
            var pages = sortedPages();
            while (true) {
                context.checkpoint();
                if (!pages.hasNext()) {
                    return;
                }
                // The iterator copies rows and resets its builder before returning.
                // Only the materialized page is additional to the live rows.
                Page page = pages.next();
                if (!context.emitOwned(output, page)) {
                    return;
                }
            }
        }
        finally {
            releaseRows();
            storage.release();
        }
    }

    // Whether an output page next to the rows fits this driver's share of the
    // query budget, and the budget funds it now. On the flat path the charge
    // keeps the sort's working memory until the sort, which releases it before
    // the first page.
    private boolean tryReserveOutputPage()
    {
        long bytes = retainedBytes();
        long transientBytes = buffer == null ? OUTPUT_BYTES : max(buffer.maxSortScratchBytes(), OUTPUT_BYTES);
        if (addExact(bytes, OUTPUT_BYTES) > finalPhaseShare() || !storage.tryReserve(addExact(bytes, transientBytes))) {
            return false;
        }
        if (buffer == null) {
            storage.set(bytes);
        }
        return true;
    }

    // Merge the runs and the sorted rows. The final merge emits, so its
    // buffers come from the query budget, within this driver's share of it;
    // merging runs into fewer runs before it uses headroom.
    private void mergeRuns(OperatorOutput output)
    {
        verify(spill != null, "Runs without spill storage");
        mergeBuffers = memory.allocate("OrderBy merge");
        try {
            long share = finalPhaseShare();
            if (hasRows() && addExact(retainedBytes(), finalMergeBytes(spill.storage(), 1, true)) > share) {
                // Nothing can reclaim the rows while they merge, so rows that leave
                // the smallest merge no room within the share become one more run.
                spillRows(false);
            }
            if (hasRows()) {
                sortForOutput();
            }
            boolean inMemoryInput = hasRows();
            // The largest final merge that fits the share next to the rows. When even
            // the smallest does not, it streams one run, and its reservation waits or
            // fails at the budget.
            int fanIn = finalFanIn(spill.storage(), share - retainedBytes(), min(spill.maxMergeFanIn(), runs.size()), inMemoryInput);

            merger = new SortedRunMerger(spill.storage(), runs, types, spill.comparator().get(), spill.maxMergeFanIn(), metrics, context);
            runs.clear();
            long preferredPassBytes = bytesPerWriter(spill.storage()) + spill.maxMergeFanIn() * bytesPerReader(spill.storage());
            while (merger.runCount() > fanIn) {
                try (MaintenanceHeadroom.Ticket ticket = memory.acquireHeadroom(minPassBytes(spill.storage()), preferredPassBytes)) {
                    merger.mergeIntermediatePass(fanIn, ticket.bytes());
                }
            }
            // Reserve the buffers only now, so they are not held idle through the passes.
            mergeBuffers.reserve(merger.finalMergeBytes(inMemoryInput));
            merger.startFinalMerge(inMemoryInput ? Optional.of(sortedPages()) : Optional.empty(), mergeBuffers.bytes());
            while (true) {
                context.checkpoint();
                Page page = merger.nextPage();
                if (page == null) {
                    break;
                }
                // The merge buffers fund the page being delivered.
                if (!output.emitPage(page)) {
                    break;
                }
            }
        }
        finally {
            SortedRunMerger finished = merger;
            merger = null;
            try {
                if (finished != null) {
                    finished.close();
                }
            }
            finally {
                releaseRows();
                // The readers have settled their IO, so their buffers are no longer in use.
                mergeBuffers.release();
                storage.release();
                // Closing a merge that stopped early records what it read.
                context.setLatestMetrics(metrics.getMetrics());
            }
        }
    }

    private long finalPhaseShare()
    {
        return context.dynamicQueryBudget().orElseThrow().finalPhaseShareBytes(liveOperators.get());
    }

    @Override
    public void close()
    {
        if (!closed) {
            closed = true;
            liveOperators.decrementAndGet();
        }
        if (spill != null) {
            reclaimable = 0;
        }
        releaseRows();
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(memory);
            if (spill != null) {
                SpillStorage spillStorage = spill.storage();
                for (SpillRunHandle run : runs) {
                    closer.register(() -> spillStorage.deleteRun(run));
                }
                if (merger != null) {
                    closer.register(merger);
                }
            }
        }
        finally {
            runs.clear();
            merger = null;
        }
    }

    // Working memory the storage charge already holds. A sort that takes more
    // than its bound fails here rather than charge the query.
    private static final class FundedScratch
            implements LocalMemoryContext
    {
        private final long fundedBytes;
        private long bytes;

        private FundedScratch(long fundedBytes)
        {
            this.fundedBytes = fundedBytes;
        }

        @Override
        public long getBytes()
        {
            return bytes;
        }

        @Override
        public ListenableFuture<Void> setBytes(long bytes)
        {
            checkArgument(bytes >= 0, "bytes is negative: %s", bytes);
            verify(bytes <= fundedBytes, "Sort working memory of %s bytes exceeds the %s bytes charged for it", bytes, fundedBytes);
            this.bytes = bytes;
            return immediateVoidFuture();
        }

        @Override
        public ListenableFuture<Void> addBytes(long delta)
        {
            return setBytes(addExact(bytes, delta));
        }

        @Override
        public boolean trySetBytes(long bytes)
        {
            setBytes(bytes);
            return true;
        }

        @Override
        public void close()
        {
            bytes = 0;
        }
    }
}
