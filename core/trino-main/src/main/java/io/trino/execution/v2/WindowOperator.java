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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Ints;
import io.airlift.stats.TDigest;
import io.trino.execution.v2.OrderByOperator.SpillPlan;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SortedRunMerger;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.operator.PagesHashStrategy;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexComparator;
import io.trino.operator.WindowFunctionDefinition;
import io.trino.operator.WindowOperator.FrameBoundKey;
import io.trino.operator.window.FrameInfo;
import io.trino.operator.window.MappedWindowFunction;
import io.trino.operator.window.Partitioner;
import io.trino.operator.window.PartitionerSupplier;
import io.trino.operator.window.RegularPartitionerSupplier;
import io.trino.operator.window.WindowPartition;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.execution.v2.IndexedPages.compactExcessSlack;
import static io.trino.execution.v2.IndexedPages.sharedLeafBytes;
import static io.trino.execution.v2.spill.SortedRunMerger.bytesPerReader;
import static io.trino.execution.v2.spill.SortedRunMerger.bytesPerWriter;
import static io.trino.execution.v2.spill.SortedRunMerger.finalFanIn;
import static io.trino.execution.v2.spill.SortedRunMerger.finalMergeBytes;
import static io.trino.execution.v2.spill.SortedRunMerger.minPassBytes;
import static io.trino.operator.PositionSearcher.findEndPosition;
import static io.trino.operator.WindowOperator.createFrameBoundComparators;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;

/**
 * A window operator whose partition evaluation delegates to a stock
 * {@link Partitioner} ({@link RegularPartitionerSupplier} for regular windows).
 * Planning must deliver each complete partition to one driver; with no
 * partition keys, a single driver must receive the entire input.
 *
 * <p>When input is pre-grouped on a subset of the partition keys, each
 * contiguous pre-grouped chunk is evaluated and emitted as soon as the
 * pre-grouped key changes, preserving pre-grouped and pre-sorted arrival order.
 * Within a chunk (or across the whole stream when ungrouped), the window sorts
 * by the remaining partition keys and ORDER BY keys. When the query spills at
 * its budget and the index does not fit, or the budget asks for memory back,
 * the sorted index becomes a run in spill storage and the window continues with
 * an empty index. At the end of the chunk, the runs and what remains in memory
 * merge into one sorted stream, which the window loads and evaluates a few
 * partitions at a time. Each partition is still loaded whole, so one larger
 * than the budget waits for memory or fails at the budget.
 */
public final class WindowOperator
        implements Operator
{
    // A run write funds the sorted page being built and the writer's buffers, next to its page serde's.
    private static final long MIN_SPILL_BYTES = DEFAULT_MAX_PAGE_SIZE_IN_BYTES + 128L * 1024;
    private static final long PREFERRED_SPILL_BYTES = DEFAULT_MAX_PAGE_SIZE_IN_BYTES + 2L * 1024 * 1024;
    // A delivered output page keeps its builder's spare capacity, up to half
    // again its size, so the drain leaves room for two pages.
    private static final long OUTPUT_BYTES = 2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
    // After the merge, evaluate the complete partitions once this much of them has loaded.
    private static final long PARTITION_BATCH_BYTES = DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
    // A final merge plans room for a batch of partitions with the merged page
    // that completes it, a copy of them while the last one moves, and the
    // output page being built. The partitions are charged as they load.
    private static final long EVALUATION_BYTES = 2 * (PARTITION_BATCH_BYTES + DEFAULT_MAX_PAGE_SIZE_IN_BYTES) + DEFAULT_MAX_PAGE_SIZE_IN_BYTES;

    /**
     * The channels a window sorts its rows by, and so merges its runs on:
     * the partition keys, then the ORDER BY keys.
     */
    public static List<Integer> sortKeyChannels(List<Integer> partitionChannels, List<Integer> sortChannels)
    {
        return ImmutableList.<Integer>builder().addAll(partitionChannels).addAll(sortChannels).build();
    }

    /**
     * The orders of {@link #sortKeyChannels}: the partition keys sort with
     * nulls last, which only makes each partition contiguous.
     */
    public static List<SortOrder> sortKeyOrders(List<Integer> partitionChannels, List<SortOrder> sortOrders)
    {
        return ImmutableList.<SortOrder>builder().addAll(nCopies(partitionChannels.size(), ASC_NULLS_LAST)).addAll(sortOrders).build();
    }

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> types,
            List<Integer> partitionChannels,
            List<Integer> preGroupedChannels,
            List<Integer> sortChannels,
            List<SortOrder> sortOrders,
            int preSortedChannelPrefix,
            List<WindowFunctionDefinition> functions,
            PagesIndex.Factory pagesIndexFactory,
            Optional<SpillPlan> spill)
    {
        return createOperatorFactory(
                operatorId,
                planNodeId,
                types,
                IntStream.range(0, types.size()).boxed().collect(toImmutableList()),
                partitionChannels,
                preGroupedChannels,
                sortChannels,
                sortOrders,
                preSortedChannelPrefix,
                functions,
                ImmutableList.of(),
                new RegularPartitionerSupplier(),
                pagesIndexFactory,
                spill);
    }

    /**
     * Full factory accepting custom {@code outputChannels}, {@code measureTypes}, and a
     * {@link PartitionerSupplier} (for example, {@code PatternRecognitionPartitionerSupplier}).
     */
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> types,
            List<Integer> outputChannels,
            List<Integer> partitionChannels,
            List<Integer> preGroupedChannels,
            List<Integer> sortChannels,
            List<SortOrder> sortOrders,
            int preSortedChannelPrefix,
            List<WindowFunctionDefinition> functions,
            List<Type> measureTypes,
            PartitionerSupplier partitionerSupplier,
            PagesIndex.Factory pagesIndexFactory,
            Optional<SpillPlan> spill)
    {
        requireNonNull(outputChannels, "outputChannels is null");
        requireNonNull(partitionChannels, "partitionChannels is null");
        requireNonNull(preGroupedChannels, "preGroupedChannels is null");
        checkArgument(partitionChannels.containsAll(preGroupedChannels), "preGroupedChannels must be a subset of partitionChannels");
        checkArgument(sortChannels.size() == sortOrders.size(), "Mismatched sort channels and orders");
        checkArgument(preSortedChannelPrefix >= 0 && preSortedChannelPrefix <= sortChannels.size(), "Cannot have more pre-sorted channels than specified sorted channels");
        checkArgument(
                preSortedChannelPrefix == 0 || ImmutableSet.copyOf(preGroupedChannels).equals(ImmutableSet.copyOf(partitionChannels)),
                "preSortedChannelPrefix can only be greater than zero if all partition channels are pre-grouped");
        requireNonNull(functions, "functions is null");
        requireNonNull(measureTypes, "measureTypes is null");
        requireNonNull(partitionerSupplier, "partitionerSupplier is null");
        requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
        requireNonNull(spill, "spill is null");

        boolean regular = partitionerSupplier instanceof RegularPartitionerSupplier;
        checkArgument(!regular || !functions.isEmpty(), "No window functions");

        List<Integer> preGrouped = ImmutableList.copyOf(preGroupedChannels);
        List<Integer> unGroupedPartitions = partitionChannels.stream()
                .filter(channel -> !preGrouped.contains(channel))
                .collect(toImmutableList());
        // Without ungrouped partition keys, each buffered chunk is one partition, so spilling cannot split it.
        checkArgument(spill.isEmpty() || !unGroupedPartitions.isEmpty(), "A window without ungrouped partition keys cannot spill");

        List<Type> sourceTypes = ImmutableList.copyOf(types);
        boolean anyFrame = functions.stream().anyMatch(function -> function.getFrameInfo().isPresent());
        checkArgument(!regular || functions.stream().allMatch(function -> function.getFrameInfo().isPresent()), "Missing regular window frame");
        List<FrameInfo> frames = anyFrame
                ? functions.stream()
                  .map(function -> function.getFrameInfo().orElseThrow(() -> new IllegalArgumentException("Missing regular window frame")))
                  .collect(toImmutableList())
                : ImmutableList.of();
        var outputTypes = ImmutableList.<Type>builder();
        for (int channel : outputChannels) {
            outputTypes.add(sourceTypes.get(channel));
        }
        outputTypes.addAll(measureTypes);
        for (WindowFunctionDefinition function : functions) {
            outputTypes.add(function.getType());
        }

        List<Integer> preSortedChannels = sortChannels.stream().limit(preSortedChannelPrefix).collect(toImmutableList());
        List<Integer> spillSortChannels = sortKeyChannels(unGroupedPartitions, sortChannels);
        List<SortOrder> spillSortOrders = sortKeyOrders(unGroupedPartitions, sortOrders);
        List<Integer> orderChannels;
        List<SortOrder> orderOrders;
        if (preSortedChannelPrefix > 0) {
            orderChannels = ImmutableList.copyOf(sortChannels.subList(preSortedChannelPrefix, sortChannels.size()));
            orderOrders = ImmutableList.copyOf(sortOrders.subList(preSortedChannelPrefix, sortOrders.size()));
        }
        else {
            orderChannels = spillSortChannels;
            orderOrders = spillSortOrders;
        }

        // Ungrouped partition keys make each group contiguous. Only ORDER BY keys
        // distinguish peers within a group, including the no-order case.
        var layout = new Layout(
                preGrouped,
                Ints.toArray(preGrouped),
                unGroupedPartitions,
                preSortedChannels,
                ImmutableList.copyOf(sortChannels),
                orderChannels,
                orderOrders,
                spillSortChannels,
                spillSortOrders,
                ImmutableList.copyOf(functions),
                frames,
                Ints.toArray(outputChannels),
                sourceTypes,
                outputTypes.build());
        Supplier<PagesIndex> indexFactory = () -> pagesIndexFactory.newPagesIndex(sourceTypes, 10_000);
        AtomicInteger liveOperators = new AtomicInteger();
        return new OperatorFactory(
                operatorId,
                planNodeId,
                WindowOperator.class.getSimpleName(),
                context -> new WindowOperator(context, layout, partitionerSupplier, indexFactory, spill, liveOperators));
    }

    private record Layout(
            List<Integer> preGroupedPartitions,
            int[] preGroupedChannels,
            List<Integer> unGroupedPartitions,
            List<Integer> preSortedChannels,
            List<Integer> peers,
            List<Integer> orderChannels,
            List<SortOrder> orderOrders,
            List<Integer> spillSortChannels,
            List<SortOrder> spillSortOrders,
            List<WindowFunctionDefinition> functions,
            List<FrameInfo> frames,
            int[] outputChannels,
            List<Type> sourceTypes,
            List<Type> outputTypes) {}

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation storage;
    @Nullable
    private final OperatorMemory.Allocation inputCopy;
    private final AggregatedMemoryContext partitionerMemory;
    private final Partitioner partitioner;
    private final boolean scopedPartitionMemory;
    private final Layout layout;
    private final Supplier<PagesIndex> indexFactory;
    // Compares pre-grouped keys across incoming rows and saved spill group rows
    @Nullable
    private final PagesHashStrategy rowPreGroupedStrategy;
    // Absent unless this query spills at its budget and headroom funds a merge pass
    @Nullable
    private final SpillPlan spill;
    // Operators of this factory that have started and not yet closed
    private final AtomicInteger liveOperators;
    @Nullable
    private PagesIndex index;
    @Nullable
    private PagesHashStrategy indexPreGroupedStrategy;
    // Single-row page of preGroupedChannels retained when the current pre-grouped chunk spilled
    @Nullable
    private Page currentPreGroupRow;
    private long sharedLeafOverlap;

    private final List<SpillRunHandle> runs = new ArrayList<>();
    private final SpillRunMetrics metrics = new SpillRunMetrics();
    @Nullable
    private SortedRunMerger merger;
    // Funds the final merge and the merged partitions being evaluated
    @Nullable
    private final OperatorMemory.Allocation mergeBuffers;
    // The final merge's share of the merge buffers
    private long mergeBytes;
    // Merged rows waiting for their partitions to end
    @Nullable
    private PagesIndex pending;
    // Read by the query budget on any thread; maintained on the driver thread
    private volatile long reclaimable;
    // A reclaim frees nothing while the index is spilling or draining
    private boolean spilling;
    private boolean finishing;
    private boolean closed;

    // The distributions the stock window operator reports
    private final TDigest indexSizes = new TDigest();
    private final TDigest indexRows = new TDigest();
    private final TDigest partitionRows = new TDigest();
    private long indexCount;

    private WindowOperator(
            ExecutionContext context,
            Layout layout,
            PartitionerSupplier partitionerSupplier,
            Supplier<PagesIndex> indexFactory,
            Optional<SpillPlan> spill,
            AtomicInteger liveOperators)
    {
        this.context = context;
        memory = OperatorMemory.create(context);
        storage = memory.allocate("Window");
        inputCopy = layout.preGroupedPartitions().isEmpty() ? null : memory.allocate("Window input");
        partitionerMemory = context.newAggregatedMemoryContext();
        partitioner = partitionerSupplier.get(partitionerMemory);
        // A regular partition only holds memory for frames that are an offset of peer groups away
        scopedPartitionMemory = !(partitionerSupplier instanceof RegularPartitionerSupplier) || layout.frames().stream().anyMatch(FrameInfo::hasGroupsOffset);
        this.layout = layout;
        this.indexFactory = indexFactory;
        this.rowPreGroupedStrategy = layout.preGroupedPartitions().isEmpty()
                ? null
                : indexFactory.get().createPagesHashStrategy(layout.preGroupedPartitions());
        // Otherwise a reservation past the budget waits or fails, as without spill storage.
        this.spill = spill
                .filter(plan -> !context.spillRuntime().failAtBudget() && memory.maxHeadroomTicketBytes() >= minPassBytes(plan.storage()))
                .orElse(null);
        this.mergeBuffers = this.spill != null ? memory.allocate("Window merge") : null;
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
                    if (spilling || finishing || index == null || index.getPositionCount() == 0) {
                        return 0;
                    }
                    return spillIndex(true);
                }
            });
        }
        this.liveOperators = liveOperators;
        liveOperators.incrementAndGet();
    }

    @Override
    public long inputDemand(long downstream)
    {
        // Window partitions must be complete before sorting and evaluation.
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        if (layout.preGroupedPartitions().isEmpty()) {
            appendToIndex(input);
            return true;
        }
        return processPreGrouped(input, output);
    }

    private void appendToIndex(Batch input)
    {
        ensureIndex();

        Page stable = input.stablePage();
        if (stable != null) {
            index.addPage(compactExcessSlack(stable));
            chargeIndex();
            return;
        }

        // A reclaim can spill the index while the copy waits for memory, so
        // measure the index again at every step of the copy.
        Batch.CopiedPage copied = input.retainFinal(bytes -> storage.setAndWait(addExact(retainedBytes(), bytes)));
        ensureIndex();
        Page page = copied.page();
        index.addPage(page);
        sharedLeafOverlap = addExact(sharedLeafOverlap, sharedLeafBytes(index, page, copied.retainedBytes()));
        chargeIndex();
    }

    private void ensureIndex()
    {
        if (index == null) {
            index = indexFactory.get();
            if (!layout.preGroupedPartitions().isEmpty()) {
                indexPreGroupedStrategy = index.createPagesHashStrategy(layout.preGroupedPartitions());
            }
        }
    }

    private boolean processPreGrouped(Batch input, OperatorOutput output)
    {
        int count = input.positionCount();
        Page stable = input.stablePage();
        Page preGroupedPage = stable != null
                ? stable.getColumns(layout.preGroupedChannels())
                : preGroupedColumns(input, count);
        int firstGroupEnd = findEndPosition(0, count, (left, right) -> rowPreGroupedStrategy.rowIdenticalToRow(left, preGroupedPage, right, preGroupedPage));
        if (firstGroupEnd == count) {
            if (!matchesCurrentPreGroup(0, preGroupedPage) && !flushGroup(output)) {
                return false;
            }
            appendToIndex(input);
            return true;
        }

        if (!matchesCurrentPreGroup(0, preGroupedPage) && !flushGroup(output)) {
            return false;
        }
        Page page = stable != null ? stable : input.retainFinal(inputCopy::setAndWait).page();
        try {
            Page splitPreGrouped = page.getColumns(layout.preGroupedChannels());
            int position = 0;
            while (position < count) {
                if (position > 0 && !flushGroup(output)) {
                    return false;
                }
                int groupEnd = position == 0
                        ? firstGroupEnd
                        : findEndPosition(position, count, (left, right) -> rowPreGroupedStrategy.rowIdenticalToRow(left, splitPreGrouped, right, splitPreGrouped));
                ensureIndex();
                index.addPage(compactExcessSlack(page.getRegion(position, groupEnd - position)));
                chargeIndex();
                position = groupEnd;
            }
            return true;
        }
        finally {
            inputCopy.release();
        }
    }

    private Page preGroupedColumns(Batch input, int count)
    {
        int[] channels = layout.preGroupedChannels();
        Block[] blocks = new Block[channels.length];
        for (int i = 0; i < channels.length; i++) {
            blocks[i] = input.block(channels[i]);
        }
        return new Page(count, blocks);
    }

    private boolean matchesCurrentPreGroup(int position, Page preGroupedPage)
    {
        if ((index == null || index.getPositionCount() == 0) && runs.isEmpty()) {
            return true;
        }
        return currentPreGroupRow != null
                ? rowPreGroupedStrategy.rowIdenticalToRow(0, currentPreGroupRow, position, preGroupedPage)
                : index.positionIdenticalToRow(indexPreGroupedStrategy, 0, position, preGroupedPage);
    }

    // TODO: Move the index charging, run writing and merging shared with OrderByOperator into one helper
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
                spillIndex(false);
            }
        }
        if (spill != null) {
            reclaimable = index == null || index.getPositionCount() == 0 ? 0 : retainedBytes();
        }
    }

    private long retainedBytes()
    {
        return index == null ? 0 : index.getEstimatedSize().toBytes() - sharedLeafOverlap;
    }

    // Sort the index, write it as a run and drop it, returning the charge released.
    private long spillIndex(boolean reclaim)
    {
        verify(spill != null && index != null, "Nothing to spill");
        spilling = true;
        try {
            return memory.spill(() -> {
                reclaimable = 0;
                long startNanos = System.nanoTime();
                // Remember the current pre-grouped key before dropping the index so incoming rows can detect a boundary.
                if (!layout.preGroupedPartitions().isEmpty() && currentPreGroupRow == null) {
                    Block[] blocks = new Block[layout.preGroupedChannels().length];
                    for (int i = 0; i < blocks.length; i++) {
                        blocks[i] = index.getSingleValueBlock(layout.preGroupedChannels()[i], 0);
                    }
                    currentPreGroupRow = new Page(1, blocks);
                }
                // The sort may reserve query memory for key prefixes, which a driver holding headroom cannot.
                index.sort(layout.spillSortChannels(), layout.spillSortOrders(), context.localMemoryContext());
                writeRun(startNanos);
                if (reclaim) {
                    metrics.recordReclaim(context.control().reclaimPriority());
                }
                context.setLatestMetrics(metrics.getMetrics());
                return dropIndex();
            });
        }
        finally {
            spilling = false;
        }
    }

    // Until the run is sealed the index stays intact, so an unwind aborts
    // only the partial run.
    private void writeRun(long startNanos)
    {
        long serdeBytes = spill.storage().writerSerdeBufferBytes(DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        try (MaintenanceHeadroom.Ticket ticket = memory.acquireHeadroom(MIN_SPILL_BYTES + serdeBytes, PREFERRED_SPILL_BYTES + serdeBytes);
                SpillRunWriter writer = spill.storage().createRun(layout.sourceTypes(), ticket.bytes() - DEFAULT_MAX_PAGE_SIZE_IN_BYTES - serdeBytes, context)) {
            // The ticket also funds the sorted page being built.
            Iterator<Page> pages = index.getSortedPages();
            while (pages.hasNext()) {
                writer.append(pages.next());
                context.checkpoint();
            }
            SpillRunHandle run = writer.seal();
            runs.add(run);
            metrics.recordSpillSince(startNanos, run);
        }
    }

    // Keep the charge of an input copy still in progress.
    private long dropIndex()
    {
        long before = storage.bytes();
        long remaining = max(0, before - retainedBytes());
        index = null;
        indexPreGroupedStrategy = null;
        sharedLeafOverlap = 0;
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
        try {
            flushGroup(output);
        }
        finally {
            partitionerMemory.close();
        }
    }

    private boolean flushGroup(OperatorOutput output)
    {
        if (spill != null && runs.isEmpty() && index != null && !fundsOutputPage()) {
            // Nothing can reclaim the index while it drains, so an output page past
            // this driver's share, or one the budget cannot fund next to it, would
            // starve the consumers downstream, fail at the hard cap, or park at a
            // budget of zero. The index becomes a run that streams back instead.
            spillIndex(false);
        }
        finishing = true;
        if (spill != null) {
            reclaimable = 0;
        }
        try {
            if (!runs.isEmpty()) {
                return mergeRuns(output);
            }
            if (index == null || index.getPositionCount() == 0) {
                return true;
            }
            sortIndex(index);
            context.checkpoint();
            return drain(index, output);
        }
        finally {
            index = null;
            indexPreGroupedStrategy = null;
            sharedLeafOverlap = 0;
            currentPreGroupRow = null;
            storage.release();
            finishing = false;
        }
    }

    private void sortIndex(PagesIndex target)
    {
        if (target.getPositionCount() <= 1 || layout.orderChannels().isEmpty()) {
            return;
        }
        if (layout.preSortedChannels().isEmpty()) {
            target.sort(layout.orderChannels(), layout.orderOrders(), context.localMemoryContext());
        }
        else {
            target.sortPresortedGroups(
                    target.createPagesIndexComparator(layout.orderChannels(), layout.orderOrders()),
                    target.createPagesHashStrategy(layout.preSortedChannels()),
                    context.localMemoryContext());
        }
    }

    // Whether an output page next to the index fits this driver's share of the
    // query budget, and the budget funds it now.
    private boolean fundsOutputPage()
    {
        long bytes = retainedBytes();
        if (addExact(bytes, OUTPUT_BYTES) > finalPhaseShare() || !storage.tryReserve(addExact(bytes, OUTPUT_BYTES))) {
            return false;
        }
        storage.set(bytes);
        return true;
    }

    // TODO: Reuse the output builder, index and functions across pre-grouped chunks, so small groups share
    //  output pages and do not each allocate an index for 10,000 positions
    private boolean drain(PagesIndex index, OperatorOutput output)
    {
        var builder = new PageBuilder(layout.outputTypes());
        if (!evaluate(index, index.getPositionCount(), builder, full -> emit(full, output))) {
            return false;
        }
        return builder.isEmpty() || emit(builder, output);
    }

    // Evaluate the partitions of a sorted index that end by `end`, emitting
    // each full output page. Returns false once downstream stops.
    private boolean evaluate(PagesIndex index, int end, PageBuilder builder, Predicate<PageBuilder> emit)
    {
        indexCount++;
        indexSizes.add(index.getEstimatedSize().toBytes());
        indexRows.add(end);
        PagesHashStrategy partitions = layout.unGroupedPartitions().isEmpty() ? null : index.createPagesHashStrategy(layout.unGroupedPartitions());
        PagesHashStrategy peers = index.createPagesHashStrategy(layout.peers());
        Map<FrameBoundKey, PagesIndexComparator> frameBoundComparators = createFrameBoundComparators(index, layout.functions());
        // Functions can retain their current window index. Keep them local
        // to this evaluation and reset them at each partition boundary.
        var functions = layout.functions().stream().map(WindowFunctionDefinition::createWindowFunction).collect(toImmutableList());
        int processed = 0;
        int start = 0;
        while (start < end) {
            int partitionEnd = partitions == null
                    ? end
                    : findEndPosition(start, end, (left, right) -> index.positionIdenticalToPosition(partitions, left, right));
            AggregatedMemoryContext partitionMemory = scopedPartitionMemory ? partitionerMemory.newAggregatedMemoryContext() : partitionerMemory;
            try {
                WindowPartition partition = partitioner.createPartition(
                        index,
                        start,
                        partitionEnd,
                        layout.outputChannels(),
                        functions,
                        layout.frames(),
                        peers,
                        frameBoundComparators,
                        partitionMemory);
                partitionRows.add(partitionEnd - start);
                while (partition.hasNext()) {
                    partition.processNextRows(builder, 1);
                    if (builder.isFull() && !emit.test(builder)) {
                        return false;
                    }
                    if ((++processed & 0xFFF) == 0) {
                        context.checkpoint();
                    }
                }
                if (scopedPartitionMemory && partitionMemory.getBytes() > 0) {
                    context.waitForMemory();
                }
            }
            finally {
                for (MappedWindowFunction function : functions) {
                    function.releaseMemory();
                }
                if (scopedPartitionMemory) {
                    partitionMemory.close();
                }
            }
            start = partitionEnd;
        }
        return true;
    }

    private boolean emit(PageBuilder builder, OperatorOutput output)
    {
        Page page = builder.build();
        builder.reset();
        storage.set(addExact(retainedBytes(), builder.getRetainedSizeInBytes()));
        return context.emitOwned(output, page);
    }

    // Merge the runs and the sorted index into one stream in window order,
    // then evaluate it partition by partition. The final merge emits, so it
    // and the partitions it loads come from the query budget, planned within
    // this driver's share of it; merging runs into fewer runs before it uses
    // headroom.
    private boolean mergeRuns(OperatorOutput output)
    {
        verify(spill != null && mergeBuffers != null, "Runs without spill storage");
        try {
            // The merge leaves room within the share to evaluate partitions next to it.
            long room = finalPhaseShare() - EVALUATION_BYTES;
            if (index != null && index.getPositionCount() > 0 && addExact(retainedBytes(), finalMergeBytes(spill.storage(), 1, true)) > room) {
                // Nothing can reclaim the index while it merges, so an index that leaves
                // the smallest merge no room within the share becomes one more run.
                spillIndex(false);
            }
            if (index != null && index.getPositionCount() > 0) {
                index.sort(layout.spillSortChannels(), layout.spillSortOrders(), context.localMemoryContext());
            }
            else {
                dropIndex();
            }
            boolean inMemoryInput = index != null;
            // The largest final merge that fits the room next to the index. When even
            // the smallest does not, it streams one run, and its reservation waits or
            // fails at the budget.
            int fanIn = finalFanIn(spill.storage(), room - retainedBytes(), min(spill.maxMergeFanIn(), runs.size()), inMemoryInput);

            merger = new SortedRunMerger(spill.storage(), runs, layout.sourceTypes(), spill.comparator().get(), spill.maxMergeFanIn(), metrics, context);
            runs.clear();
            long preferredPassBytes = bytesPerWriter(spill.storage()) + spill.maxMergeFanIn() * bytesPerReader(spill.storage());
            while (merger.runCount() > fanIn) {
                try (MaintenanceHeadroom.Ticket ticket = memory.acquireHeadroom(minPassBytes(spill.storage()), preferredPassBytes)) {
                    merger.mergeIntermediatePass(fanIn, ticket.bytes());
                }
            }
            // Reserve the buffers only now, so they are not held idle through the passes.
            mergeBytes = finalMergeBytes(spill.storage(), merger.runCount(), inMemoryInput);
            mergeBuffers.reserve(mergeBytes);
            merger.startFinalMerge(inMemoryInput ? Optional.of(index.getSortedPages()) : Optional.empty(), mergeBytes);
            return evaluateMerged(output);
        }
        finally {
            SortedRunMerger finished = merger;
            merger = null;
            index = null;
            indexPreGroupedStrategy = null;
            sharedLeafOverlap = 0;
            pending = null;
            try {
                if (finished != null) {
                    finished.close();
                }
            }
            finally {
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

    // Load the merged rows into an index and evaluate its complete partitions
    // once a batch of them has loaded. The last partition may continue in the
    // next merged page, so it moves to a fresh index. A partition moves at
    // most once: once it starts an index, it is evaluated in place when it ends.
    private boolean evaluateMerged(OperatorOutput output)
    {
        var builder = new PageBuilder(layout.outputTypes());
        Predicate<PageBuilder> emit = full -> emitMerged(full, output);
        pending = indexFactory.get();
        PagesHashStrategy keys = pending.createPagesHashStrategy(layout.unGroupedPartitions());
        int lastStart = 0;
        while (true) {
            context.checkpoint();
            Page page = merger.nextPage();
            if (page == null) {
                break;
            }
            int previousCount = pending.getPositionCount();
            pending.addPage(page);
            chargeMerged(addExact(pending.getEstimatedSize().toBytes(), builder.getRetainedSizeInBytes()));
            lastStart = lastPartitionStart(pending, keys, previousCount, lastStart);
            if (lastStart == 0 || pending.getEstimatedSize().toBytes() < PARTITION_BATCH_BYTES) {
                continue;
            }
            if (!evaluate(pending, lastStart, builder, emit)) {
                return false;
            }
            PagesIndex last = indexFactory.get();
            Iterator<Page> rows = pending.getSortedPages(lastStart, pending.getPositionCount());
            while (rows.hasNext()) {
                last.addPage(rows.next());
                chargeMerged(addExact(pending.getEstimatedSize().toBytes(), last.getEstimatedSize().toBytes() + builder.getRetainedSizeInBytes()));
            }
            pending = last;
            keys = pending.createPagesHashStrategy(layout.unGroupedPartitions());
            lastStart = 0;
            chargeMerged(addExact(pending.getEstimatedSize().toBytes(), builder.getRetainedSizeInBytes()));
        }
        if (!evaluate(pending, pending.getPositionCount(), builder, emit)) {
            return false;
        }
        return builder.isEmpty() || emitMerged(builder, output);
    }

    // Start of the last partition in a sorted index that grew from
    // `previousCount` rows, whose last partition started at `previousStart`.
    private static int lastPartitionStart(PagesIndex index, PagesHashStrategy keys, int previousCount, int previousStart)
    {
        int last = index.getPositionCount() - 1;
        if (previousCount > 0 && index.positionIdenticalToPosition(keys, previousCount - 1, last)) {
            return previousStart;
        }
        // The rows of the last partition form a suffix of the new rows.
        int low = previousCount;
        int high = last;
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (index.positionIdenticalToPosition(keys, middle, last)) {
                high = middle;
            }
            else {
                low = middle + 1;
            }
        }
        return high;
    }

    // The merge buffers fund the page being delivered, as they fund a merged page.
    private boolean emitMerged(PageBuilder builder, OperatorOutput output)
    {
        Page page = builder.build();
        builder.reset();
        chargeMerged(addExact(pending.getEstimatedSize().toBytes(), builder.getRetainedSizeInBytes() + page.getRetainedSizeInBytes()));
        return output.emitPage(page);
    }

    // Charge the merged partitions and output next to the final merge. Past
    // the budget the charge waits for memory or fails at the budget.
    private void chargeMerged(long bytes)
    {
        mergeBuffers.setAndWait(addExact(mergeBytes, bytes));
    }

    // Merge the distributions into the spill metrics already reported
    private void reportDistributions()
    {
        // Drivers that evaluated no index report nothing, so the count of each distribution leaves them out
        if (indexCount == 0) {
            return;
        }
        ImmutableMap.Builder<String, Metric<?>> distributions = ImmutableMap.builder();
        distributions.put("Index size distribution (bytes)", new TDigestHistogram(indexSizes));
        distributions.put("Index rows distribution", new TDigestHistogram(indexRows));
        distributions.put("Indexes per driver distribution", TDigestHistogram.fromValue(indexCount));
        // A driver that fails before its first partition has an index but no partitions
        if (partitionRows.getCount() > 0) {
            distributions.put("Partition rows distribution", new TDigestHistogram(partitionRows));
        }
        context.mergeLatestMetrics(new Metrics(distributions.buildOrThrow()));
    }

    @Override
    public void close()
    {
        if (!closed) {
            closed = true;
            liveOperators.decrementAndGet();
            reportDistributions();
        }
        if (spill != null) {
            reclaimable = 0;
        }
        index = null;
        indexPreGroupedStrategy = null;
        currentPreGroupRow = null;
        sharedLeafOverlap = 0;
        pending = null;
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(partitionerMemory::close);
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
}
