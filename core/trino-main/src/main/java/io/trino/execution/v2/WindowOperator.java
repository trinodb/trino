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
import io.trino.execution.v2.ColumnarWindow.ColumnarFunction;
import io.trino.execution.v2.OrderByOperator.FundedScratch;
import io.trino.execution.v2.OrderByOperator.SpillPlan;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SortedRunMerger;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.operator.FlatSortBuffer;
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.operator.PagesHashStrategy;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexComparator;
import io.trino.operator.WindowFunctionDefinition;
import io.trino.operator.WindowOperator.FrameBoundKey;
import io.trino.operator.window.FrameInfo;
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
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterators.singletonIterator;
import static io.trino.execution.v2.IndexedPages.compactExcessSlack;
import static io.trino.execution.v2.IndexedPages.sharedLeafBytes;
import static io.trino.execution.v2.spill.SortedRunMerger.bytesPerReader;
import static io.trino.execution.v2.spill.SortedRunMerger.bytesPerWriter;
import static io.trino.execution.v2.spill.SortedRunMerger.finalFanIn;
import static io.trino.execution.v2.spill.SortedRunMerger.finalMergeBytes;
import static io.trino.execution.v2.spill.SortedRunMerger.minPassBytes;
import static io.trino.operator.PositionSearcher.findEndPosition;
import static io.trino.operator.WindowOperator.createFrameBoundComparators;
import static io.trino.operator.WindowOperator.findLastGroupStart;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;

/**
 * A window operator whose partition evaluation delegates to a stock
 * {@link Partitioner} ({@link RegularPartitionerSupplier} for regular windows).
 * Planning must deliver each complete partition to one driver; with no
 * partition keys, a single driver must receive the entire input.
 *
 * <p>When input is pre-grouped on a subset of the partition keys, each
 * contiguous pre-grouped chunk is evaluated and emitted with the input page that
 * ends it, preserving pre-grouped and pre-sorted arrival order. Chunks that
 * start and end in one input page are evaluated together. Within a chunk (or
 * across the whole stream when ungrouped), the window sorts by the remaining
 * partition keys and ORDER BY keys. When the query spills at
 * its budget and the rows do not fit, or the budget asks for memory back,
 * the sorted rows become a run in spill storage and the window continues with
 * no rows in memory. At the end of the chunk, the runs and what remains in memory
 * merge into one sorted stream, which the window loads and evaluates a few
 * partitions at a time. Each partition is still loaded whole, so one larger
 * than the budget waits for memory or fails at the budget.
 *
 * <p>With a compiled flat sort, the rows are copied into a {@link FlatSortBuffer}
 * and radix sorted, rather than indexed in place. The
 * sorted rows are then loaded and evaluated a few partitions at a time, as after
 * a merge, so a partition is held twice while it is evaluated: once in the buffer
 * and once in the index that evaluates it. When the query spills at its budget,
 * rows that leave no room for a second copy become a run instead. A flat sort
 * requires ungrouped partition keys, which split the rows into batches, and no
 * pre-sorted ORDER BY prefix.
 *
 * <p>When every function can be evaluated by {@link ColumnarWindow}, the sorted rows
 * go through it a page at a time instead of an index, and their blocks become output.
 * While no function waits for a peer group or partition to end, only a few pages are held
 * next to the sorted rows. Otherwise the pages of such a group wait, which holds its rows
 * twice, and all rows can be in one group. Rows sorted in an index are then evaluated in
 * place in regular partitions instead, so that the index stays their only copy, unless they
 * are the chunks of one input page and known to be small once sorting expands their
 * dictionaries and runs.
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
    // Evaluation that streams by column fits the same room: a sorted page and
    // the next one, a page of function values, and the working memory of the
    // rows of a page.
    private static final long EVALUATION_BYTES = 2 * (PARTITION_BATCH_BYTES + DEFAULT_MAX_PAGE_SIZE_IN_BYTES) + DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
    // With fewer rows, the buffer's fixed first allocations dominate its bytes per row
    private static final int MIN_ESTIMATE_ROWS = 1024;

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

    /**
     * The {@code measureTypes} are empty except for a custom {@link PartitionerSupplier} (for
     * example, {@code PatternRecognitionPartitionerSupplier}), which outputs measures.
     * A {@code compiledSort} sorts every input channel by {@link #sortKeyChannels} in
     * {@link #sortKeyOrders}, and requires ungrouped partition keys and no pre-sorted prefix.
     * The {@code columnarFunctions} are the same {@code functions} for evaluation by column, or
     * empty when some function needs a {@link Partitioner}.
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
            List<ColumnarFunction> columnarFunctions,
            PagesIndex.Factory pagesIndexFactory,
            Optional<CompiledSort> compiledSort,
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
        requireNonNull(columnarFunctions, "columnarFunctions is null");
        requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
        requireNonNull(compiledSort, "compiledSort is null");
        requireNonNull(spill, "spill is null");

        boolean regular = partitionerSupplier instanceof RegularPartitionerSupplier;
        checkArgument(!regular || !functions.isEmpty(), "No window functions");
        checkArgument(columnarFunctions.isEmpty() || (regular && columnarFunctions.size() == functions.size()), "Mismatched columnar functions");

        List<Integer> preGrouped = ImmutableList.copyOf(preGroupedChannels);
        List<Integer> unGroupedPartitions = partitionChannels.stream()
                .filter(channel -> !preGrouped.contains(channel))
                .collect(toImmutableList());
        // Without ungrouped partition keys, each buffered chunk is one partition, so spilling cannot split it.
        checkArgument(spill.isEmpty() || !unGroupedPartitions.isEmpty(), "A window without ungrouped partition keys cannot spill");
        // Each flat sorted chunk is evaluated a batch of partitions at a time, next to the buffer.
        checkArgument(compiledSort.isEmpty() || (!unGroupedPartitions.isEmpty() && preSortedChannelPrefix == 0), "A flat sort requires ungrouped partition keys and no pre-sorted prefix");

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
                ImmutableList.copyOf(partitionChannels),
                ImmutableList.<Integer>builder().addAll(preGrouped).addAll(preSortedChannels).build(),
                ImmutableList.copyOf(sortChannels),
                orderChannels,
                orderOrders,
                spillSortChannels,
                spillSortOrders,
                ImmutableList.copyOf(functions),
                frames,
                ImmutableList.copyOf(columnarFunctions),
                Ints.toArray(outputChannels),
                sourceTypes,
                outputTypes.build(),
                compiledSort.orElse(null));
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
            List<Integer> partitions,
            // Input rows that agree on these channels are next to each other
            List<Integer> arrivalOrder,
            List<Integer> peers,
            List<Integer> orderChannels,
            List<SortOrder> orderOrders,
            List<Integer> spillSortChannels,
            List<SortOrder> spillSortOrders,
            List<WindowFunctionDefinition> functions,
            List<FrameInfo> frames,
            // The functions for evaluation by column; empty when some function needs a partitioner
            List<ColumnarFunction> columnarFunctions,
            int[] outputChannels,
            List<Type> sourceTypes,
            List<Type> outputTypes,
            // Sorts every source channel by the spill sort keys; absent to sort in a pages index
            @Nullable CompiledSort compiledSort)
    {
        private boolean evaluatesByColumn()
        {
            return !columnarFunctions.isEmpty();
        }

        // Whether no function waits for the end of a peer group or partition
        private boolean streamsByColumn()
        {
            return evaluatesByColumn() && !ColumnarWindow.holdsGroups(columnarFunctions);
        }
    }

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
    private final int[] allChannels;
    // Compares pre-grouped keys across incoming rows and the key of the current chunk
    @Nullable
    private final PagesHashStrategy rowPreGroupedStrategy;
    // Compares pages of one key column, by its channel
    private final Map<Integer, PagesHashStrategy> keyStrategies = new HashMap<>();
    // Absent unless this query spills at its budget and headroom funds a merge pass
    @Nullable
    private final SpillPlan spill;
    // Operators of this factory that have started and not yet closed
    private final AtomicInteger liveOperators;
    // Exactly one of buffer and index holds the rows, as the layout has a compiled sort or not.
    // The buffer holds at least one row.
    @Nullable
    private FlatSortBuffer buffer;
    @Nullable
    private PagesIndex index;
    // Single-row page of preGroupedChannels, kept from the start of a pre-grouped chunk until it is evaluated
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
    // Sorted rows waiting for their partitions to end
    @Nullable
    private PagesIndex pending;
    // Read by the query budget on any thread; maintained on the driver thread
    private volatile long reclaimable;
    // A reclaim frees nothing while the rows are spilling or draining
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
        allChannels = IntStream.range(0, layout.sourceTypes().size()).toArray();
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
            appendRows(input);
            return true;
        }
        return processPreGrouped(input, output);
    }

    private void appendRows(Batch input)
    {
        Page rows = input.stablePage();
        if (rows == null && layout.compiledSort() != null) {
            // The buffer copies the rows, so a borrowed batch is read in place and never retained.
            rows = new Page(input.positionCount(), input.blocks(allChannels));
        }
        if (rows != null) {
            appendRows(rows);
            return;
        }

        ensureIndex();
        // A reclaim can spill the index while the copy waits for memory, so
        // measure the index again at every step of the copy.
        Batch.CopiedPage copied = input.retainFinal(bytes -> storage.setAndWait(addExact(retainedBytes(), bytes)));
        ensureIndex();
        Page page = copied.page();
        index.addPage(page);
        sharedLeafOverlap = addExact(sharedLeafOverlap, sharedLeafBytes(index, page, copied.retainedBytes()));
        chargeIndex();
    }

    // Add rows of a page, which can be borrowed only when they go to a buffer, which copies them
    private void appendRows(Page rows)
    {
        if (layout.compiledSort() != null) {
            addToBuffer(rows);
            return;
        }
        ensureIndex();
        index.addPage(compactExcessSlack(rows));
        chargeIndex();
    }

    private void ensureIndex()
    {
        if (index == null) {
            index = indexFactory.get();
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
        if (!matchesCurrentPreGroup(preGroupedPage) && !flushGroup(output)) {
            return false;
        }
        if (currentPreGroupRow == null) {
            startPreGroup(preGroupedPage, 0);
        }
        if (firstGroupEnd == count) {
            appendRows(input);
            return true;
        }
        Page page;
        if (stable != null) {
            page = stable;
        }
        else if (layout.compiledSort() != null) {
            // Each group is copied as it is added or evaluated, so the batch is read in place.
            page = new Page(count, input.blocks(allChannels));
        }
        else {
            page = input.retainFinal(inputCopy::setAndWait).page();
        }
        try {
            Page splitPreGrouped = page.getColumns(layout.preGroupedChannels());
            appendRows(page.getRegion(0, firstGroupEnd));
            if (!flushGroup(output)) {
                return false;
            }
            int lastGroupStart = findLastGroupStart(splitPreGrouped, rowPreGroupedStrategy);
            if (lastGroupStart > firstGroupEnd && !evaluateCompleteGroups(page.getRegion(firstGroupEnd, lastGroupStart - firstGroupEnd), output)) {
                return false;
            }
            startPreGroup(splitPreGrouped, lastGroupStart);
            appendRows(page.getRegion(lastGroupStart, count - lastGroupStart));
            return true;
        }
        finally {
            inputCopy.release();
        }
    }

    // Evaluate the pre-grouped chunks that start and end in one input page together, as setting up
    // the evaluation costs more than a small chunk. They never spill, because an index of them only
    // has the blocks of the page.
    private boolean evaluateCompleteGroups(Page rows, OperatorOutput output)
    {
        verify(!hasRows() && runs.isEmpty(), "The previous chunk is not evaluated");
        finishing = true;
        try {
            if (layout.evaluatesByColumn() && layout.orderChannels().isEmpty()) {
                // The rows are in window order already, so their blocks become output. They are not
                // borrowed, because only rows for the flat sort are read in place.
                return evaluateColumns(supplier(singletonIterator(compactExcessSlack(rows))), layout.partitions(), this::chargeEvaluation, output);
            }
            index = indexFactory.get();
            index.addPage(rows);
            storage.setAndWait(retainedBytes());
            sortIndex(index, layout.arrivalOrder());
            context.checkpoint();
            if (layout.streamsByColumn() || (layout.evaluatesByColumn() && maxExpandedBytes(rows) <= OUTPUT_BYTES)) {
                return evaluateColumns(supplier(index.getSortedPages()), layout.partitions(), this::chargeEvaluation, output);
            }
            return drain(index, layout.partitions(), output);
        }
        finally {
            releaseRows();
            storage.release();
            finishing = false;
        }
    }

    // The most that a sorted copy of the rows takes, which has the values of dictionaries and runs in every row
    private static long maxExpandedBytes(Page rows)
    {
        long bytes = 0;
        for (int channel = 0; channel < rows.getChannelCount(); channel++) {
            bytes += BatchCopy.maxExpandedSizeInBytes(rows.getBlock(channel));
        }
        return bytes;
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

    // Whether the first row continues the current pre-grouped chunk, or there is none
    private boolean matchesCurrentPreGroup(Page preGroupedPage)
    {
        return currentPreGroupRow == null || rowPreGroupedStrategy.rowIdenticalToRow(0, currentPreGroupRow, 0, preGroupedPage);
    }

    // Keep the key of the pre-grouped chunk that starts at this row. Its rows can become a run, and a buffer
    // cannot compare them in place. The page can be borrowed, so the key is a copy, even of the value of a
    // run-length encoded block.
    private void startPreGroup(Page preGroupedPage, int position)
    {
        int[] positions = {position};
        Block[] blocks = new Block[preGroupedPage.getChannelCount()];
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = BatchCopy.copy(preGroupedPage.getBlock(i), positions, 0, 1);
        }
        currentPreGroupRow = new Page(1, blocks);
    }

    // TODO: Move the index charging, buffer handling, run writing and merging shared with OrderByOperator into one helper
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

    // Add rows of one pre-grouped chunk to the buffer. The flat sort's working memory has no
    // smaller fallback, so the storage charge holds it: where the query spills, as the rows
    // arrive, so a reclaim sorts without growing the query's memory; otherwise once the chunk is
    // evaluated, which waits for memory or fails at the limit.
    private void addToBuffer(Page page)
    {
        if (spill != null && buffer != null) {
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
            if (bufferedRows + (long) rows >= FlatSortBuffer.MAX_ROWS || !storage.tryReserve(addExact(bufferedBytes, incomingBytes))) {
                spillRows(false);
            }
        }
        if (buffer == null) {
            buffer = new FlatSortBuffer(layout.compiledSort());
        }
        buffer.addPage(page);
        if (spill == null) {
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

    // Sort the rows by the spill sort keys. The flat sort takes its working memory from the
    // storage charge, which already holds it, so it neither grows the query's memory nor waits
    // for it, and its working memory is released once it ends. The pages index sort may reserve
    // query memory for key prefixes, which a driver holding headroom cannot.
    private void sortRows()
    {
        if (buffer == null) {
            index.sort(layout.spillSortChannels(), layout.spillSortOrders(), context.localMemoryContext());
            return;
        }
        long scratchBytes = buffer.maxSortScratchBytes();
        long chargedScratchBytes = storage.bytes() - buffer.retainedSizeInBytes();
        verify(chargedScratchBytes >= scratchBytes, "Storage charge funds %s bytes of sort working memory, less than the %s bytes the sort may take", chargedScratchBytes, scratchBytes);
        buffer.sort(new FundedScratch(scratchBytes));
    }

    private Iterator<Page> sortedPages()
    {
        return buffer != null ? buffer.sortedPages() : index.getSortedPages();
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
                SpillRunWriter writer = spill.storage().createRun(layout.sourceTypes(), ticket.bytes() - DEFAULT_MAX_PAGE_SIZE_IN_BYTES - serdeBytes, context)) {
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
        try {
            flushGroup(output);
        }
        finally {
            partitionerMemory.close();
        }
    }

    private boolean flushGroup(OperatorOutput output)
    {
        if (spill != null && runs.isEmpty() && hasRows() && !fundsEvaluation()) {
            // Nothing can reclaim the rows while they drain, so output past this
            // driver's share, or output the budget cannot fund next to them, would
            // starve the consumers downstream, fail at the hard cap, or park at a
            // budget of zero. The rows become a run that streams back instead.
            spillRows(false);
        }
        finishing = true;
        if (spill != null) {
            reclaimable = 0;
        }
        try {
            if (!runs.isEmpty()) {
                return mergeRuns(output);
            }
            if (!hasRows()) {
                return true;
            }
            if (buffer != null) {
                if (spill == null) {
                    // Wait for the sort's working memory, or fail at the limit.
                    storage.reserve(bufferBytes());
                }
                sortRows();
                storage.set(retainedBytes());
                context.checkpoint();
                return evaluateSorted(supplier(buffer.sortedPages()), this::chargeEvaluation, output);
            }
            sortIndex(index, layout.preSortedChannels());
            context.checkpoint();
            if (layout.streamsByColumn()) {
                return evaluateColumns(supplier(index.getSortedPages()), layout.unGroupedPartitions(), this::chargeEvaluation, output);
            }
            return drain(index, layout.unGroupedPartitions(), output);
        }
        finally {
            releaseRows();
            currentPreGroupRow = null;
            // The sorted rows' last batch is released with the charge that funds it.
            pending = null;
            storage.release();
            finishing = false;
        }
    }

    // Sort by the order channels within the rows that agree on the sorted channels
    private void sortIndex(PagesIndex target, List<Integer> sortedChannels)
    {
        if (target.getPositionCount() <= 1 || layout.orderChannels().isEmpty()) {
            return;
        }
        if (sortedChannels.isEmpty()) {
            target.sort(layout.orderChannels(), layout.orderOrders(), context.localMemoryContext());
        }
        else {
            target.sortPresortedGroups(
                    target.createPagesIndexComparator(layout.orderChannels(), layout.orderOrders()),
                    target.createPagesHashStrategy(sortedChannels),
                    context.localMemoryContext());
        }
    }

    // Whether evaluating the rows in memory fits this driver's share of the query budget, and
    // the budget funds it now. The charge of a buffer keeps the sort's working memory until the
    // sort, which releases it.
    private boolean fundsEvaluation()
    {
        long bytes = retainedBytes();
        long evaluationBytes = evaluationBytes();
        long transientBytes = buffer == null ? evaluationBytes : max(buffer.maxSortScratchBytes(), evaluationBytes);
        if (addExact(bytes, evaluationBytes) > finalPhaseShare() || !storage.tryReserve(addExact(bytes, transientBytes))) {
            return false;
        }
        if (buffer == null) {
            storage.set(bytes);
        }
        return true;
    }

    // The memory that evaluating the rows needs next to them. Evaluation that streams by column holds
    // a few pages. An index otherwise evaluates in place next to an output page. The sorted rows of a
    // buffer are evaluated a batch of partitions at a time, as after a merge, or by column, and either
    // can need a copy of all rows next to the buffer.
    // TODO: Require only what the largest partition needs instead of a copy of all rows, so that inputs
    //  with small partitions do not spill once they exceed about half the driver's share
    private long evaluationBytes()
    {
        if (layout.streamsByColumn()) {
            return EVALUATION_BYTES;
        }
        if (buffer == null) {
            return OUTPUT_BYTES;
        }
        // Pages that wait for a group to end hold their function values too
        long copyBytes = addExact(buffer.estimateCopyBytes(), ColumnarWindow.valueBytes(layout.columnarFunctions(), buffer.positionCount()));
        return max(EVALUATION_BYTES, addExact(copyBytes, OUTPUT_BYTES));
    }

    private boolean drain(PagesIndex index, List<Integer> partitionChannels, OperatorOutput output)
    {
        var builder = new PageBuilder(layout.outputTypes());
        if (!evaluate(index, partitionChannels, index.getPositionCount(), builder, full -> emit(full, output))) {
            return false;
        }
        return builder.isEmpty() || emit(builder, output);
    }

    // Evaluate the partitions of a sorted index that end by `end`, emitting
    // each full output page. Returns false once downstream stops.
    private boolean evaluate(PagesIndex index, List<Integer> partitionChannels, int end, PageBuilder builder, Predicate<PageBuilder> emit)
    {
        indexCount++;
        indexSizes.add(index.getEstimatedSize().toBytes());
        indexRows.add(end);
        PagesHashStrategy partitions = partitionChannels.isEmpty() ? null : index.createPagesHashStrategy(partitionChannels);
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

    // Merge the runs and the sorted rows into one stream in window order,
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
            if (hasRows() && addExact(retainedBytes(), finalMergeBytes(spill.storage(), 1, true)) > room) {
                // Nothing can reclaim the rows while they merge, so rows that leave
                // the smallest merge no room within the share become one more run.
                spillRows(false);
            }
            if (hasRows()) {
                sortRows();
                if (buffer != null) {
                    // Release the flat sort's working memory before the merge.
                    storage.set(buffer.retainedSizeInBytes());
                }
            }
            else {
                dropRows();
            }
            boolean inMemoryInput = hasRows();
            // The largest final merge that fits the room next to the rows. When even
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
            merger.startFinalMerge(inMemoryInput ? Optional.of(sortedPages()) : Optional.empty(), mergeBytes);
            return evaluateSorted(merger::nextPage, this::chargeMerged, output);
        }
        finally {
            SortedRunMerger finished = merger;
            merger = null;
            releaseRows();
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

    // Evaluate the sorted rows, from a merge or a sorted buffer, by column if
    // every function can be. Otherwise load them into an index and evaluate
    // its complete partitions once a batch of them has loaded. The last
    // partition may continue in the next sorted page, so it moves to a fresh
    // index. A partition moves at most once: once it starts an index, it
    // is evaluated in place when it ends. The charge receives the bytes of the
    // loaded partitions and output, next to what funds the sorted pages; past
    // the budget it waits for memory or fails at the budget.
    private boolean evaluateSorted(Supplier<Page> sortedPages, LongConsumer charge, OperatorOutput output)
    {
        if (layout.evaluatesByColumn()) {
            return evaluateColumns(sortedPages, layout.unGroupedPartitions(), charge, output);
        }
        var builder = new PageBuilder(layout.outputTypes());
        Predicate<PageBuilder> emit = full -> emitSorted(full, charge, output);
        pending = indexFactory.get();
        PagesHashStrategy keys = pending.createPagesHashStrategy(layout.unGroupedPartitions());
        int lastStart = 0;
        while (true) {
            context.checkpoint();
            // Null once the rows end
            Page page = sortedPages.get();
            if (page == null) {
                break;
            }
            int previousCount = pending.getPositionCount();
            pending.addPage(page);
            charge.accept(addExact(pending.getEstimatedSize().toBytes(), builder.getRetainedSizeInBytes()));
            lastStart = lastPartitionStart(pending, keys, previousCount, lastStart);
            if (lastStart == 0 || pending.getEstimatedSize().toBytes() < PARTITION_BATCH_BYTES) {
                continue;
            }
            if (!evaluate(pending, layout.unGroupedPartitions(), lastStart, builder, emit)) {
                return false;
            }
            PagesIndex last = indexFactory.get();
            Iterator<Page> rows = pending.getSortedPages(lastStart, pending.getPositionCount());
            while (rows.hasNext()) {
                last.addPage(rows.next());
                charge.accept(addExact(pending.getEstimatedSize().toBytes(), last.getEstimatedSize().toBytes() + builder.getRetainedSizeInBytes()));
            }
            pending = last;
            keys = pending.createPagesHashStrategy(layout.unGroupedPartitions());
            lastStart = 0;
            charge.accept(addExact(pending.getEstimatedSize().toBytes(), builder.getRetainedSizeInBytes()));
        }
        if (!evaluate(pending, layout.unGroupedPartitions(), pending.getPositionCount(), builder, emit)) {
            return false;
        }
        return builder.isEmpty() || emitSorted(builder, charge, output);
    }

    // Evaluate the functions a column at a time over the sorted rows, whose blocks become the output.
    // The charge receives the bytes of the pages that wait for a peer group or partition to end, and
    // of the page being delivered, next to what funds the rows the sorted pages are read from.
    private boolean evaluateColumns(Supplier<Page> sortedPages, List<Integer> partitionChannels, LongConsumer charge, OperatorOutput output)
    {
        var window = new ColumnarWindow(
                layout.columnarFunctions(),
                layout.outputChannels(),
                layout.sourceTypes(),
                partitionChannels,
                layout.peers(),
                channel -> keyStrategies.computeIfAbsent(channel, _ -> indexFactory.get().createPagesHashStrategy(ImmutableList.of(channel))),
                partitionRows::add);
        // The values of many functions can outgrow a page of narrow rows, and a page without columns has no
        // size limit, so larger pages are evaluated a region at a time
        int maxRows = window.maxPageRows();
        long rows = 0;
        long bytes = 0;
        try {
            while (true) {
                // Null once the rows end
                Page page = sortedPages.get();
                if (page == null) {
                    window.finish();
                    return emitEvaluated(window, 0, charge, output);
                }
                // The sorted pages can build the next page while they return this one, so leave room for it.
                long pageBytes = page.getRetainedSizeInBytes();
                int count = page.getPositionCount();
                rows += count;
                bytes += pageBytes;
                int start = 0;
                while (start < count) {
                    int end = start + min(maxRows, count - start);
                    // The regions share the blocks of the page, which count with the last region, and until then here
                    boolean last = end == count;
                    window.addPage(page.getRegion(start, end - start), last ? pageBytes : 0);
                    if (!emitEvaluated(window, last ? pageBytes : 2 * pageBytes, charge, output)) {
                        return false;
                    }
                    context.checkpoint();
                    start = end;
                }
            }
        }
        finally {
            // The sorted rows count as one index
            if (rows > 0) {
                indexCount++;
                indexSizes.add(bytes);
                indexRows.add(rows);
            }
        }
    }

    // Emit the pages whose function values are all written. The charge covers the page being delivered
    // and the pages that wait, next to these other bytes.
    private static boolean emitEvaluated(ColumnarWindow window, long otherBytes, LongConsumer charge, OperatorOutput output)
    {
        while (true) {
            charge.accept(addExact(window.retainedBytes(), otherBytes));
            Page page = window.nextPage();
            if (page == null) {
                return true;
            }
            if (!output.emitPage(page)) {
                return false;
            }
        }
    }

    // The pages, and then null
    private static Supplier<Page> supplier(Iterator<Page> pages)
    {
        return () -> pages.hasNext() ? pages.next() : null;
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

    // The charge funds the page being delivered, as it funds a sorted page.
    private boolean emitSorted(PageBuilder builder, LongConsumer charge, OperatorOutput output)
    {
        Page page = builder.build();
        builder.reset();
        charge.accept(addExact(pending.getEstimatedSize().toBytes(), builder.getRetainedSizeInBytes() + page.getRetainedSizeInBytes()));
        return output.emitPage(page);
    }

    // Charge the evaluation next to the rows in the buffer or index
    private void chargeEvaluation(long bytes)
    {
        storage.setAndWait(addExact(retainedBytes(), bytes));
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
        // Drivers that evaluated no rows report nothing, so the count of each distribution leaves them out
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
        releaseRows();
        currentPreGroupRow = null;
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
