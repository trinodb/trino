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
import com.google.common.primitives.Ints;
import io.trino.operator.GroupedTopNRowNumberBuilder;
import io.trino.operator.NoChannelGroupByHash;
import io.trino.operator.PageOrdering;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

public final class TopNOperator
        implements Operator
{
    // Until survivors are copied, the heap reads only the sort keys. Every
    // other channel of the page it compares shares one placeholder.
    private static final Block PLACEHOLDER = BIGINT.createNullBlock();

    // The batches a driver takes unfiltered after the bound drops no row of a
    // batch. The pause doubles up to the maximum until the bound drops a row.
    private static final int MIN_FILTER_PAUSE = 4;
    private static final int MAX_FILTER_PAUSE = 16;

    /**
     * The drivers of the factory share a bound on the rows that can be in the
     * result, so every one of them must feed the same TopN.
     */
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<? extends Type> types,
            List<Integer> sortChannels,
            int count,
            PageOrdering ordering)
    {
        checkArgument(count >= 0, "count is negative");
        checkArgument(!sortChannels.isEmpty(), "No sort keys");
        requireNonNull(ordering, "ordering is null");
        if (count == 0) {
            return new OperatorFactory(operatorId, planNodeId, LimitOperator.class.getSimpleName(), _ -> new LimitOperator(0));
        }

        List<Type> sourceTypes = ImmutableList.copyOf(types);
        int[] keys = Ints.toArray(sortChannels);
        // The bound compares prefixes of the first sort key
        SharedTopNThreshold threshold = ordering.hasSortKeyPrefixes() ? new SharedTopNThreshold(ordering, keys[0], count) : null;
        return new OperatorFactory(operatorId, planNodeId, TopNOperator.class.getSimpleName(), context -> new TopNOperator(context, sourceTypes, keys, count, ordering, threshold));
    }

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation storage;
    private final int channelCount;
    private final int[] channels;
    private final int[] sortChannels;
    private final Supplier<GroupedTopNRowNumberBuilder> builderFactory;
    @Nullable
    private final SharedTopNThreshold threshold;

    @Nullable
    private GroupedTopNRowNumberBuilder builder;

    // The length of the next pause, and the batches left in the current one
    private int filterPause = MIN_FILTER_PAUSE;
    private int remainingUnfilteredBatches;

    private TopNOperator(ExecutionContext context, List<Type> types, int[] sortChannels, int count, PageOrdering ordering, @Nullable SharedTopNThreshold threshold)
    {
        this.context = context;
        memory = OperatorMemory.create(context);
        storage = memory.allocate("TopN");
        channelCount = types.size();
        channels = IntStream.range(0, channelCount).toArray();
        this.sortChannels = sortChannels;
        builderFactory = () -> new GroupedTopNRowNumberBuilder(types, ordering, count, false, new int[0], new NoChannelGroupByHash());
        this.threshold = threshold;
    }

    @Override
    public long inputDemand(long downstream)
    {
        // Even the last input row can displace the best candidate.
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int positionCount = input.positionCount();
        if (positionCount == 0) {
            return true;
        }
        if (builder == null) {
            builder = builderFactory.get();
        }

        // The scratch that grows with the page even if the heap rejects it:
        // group IDs, sort key prefixes, the row IDs of a page that enters the
        // heap, and the comparison page and its block arrays. Include the
        // positions and row IDs that index and copy survivors, as if every row
        // survives.
        long scratch = 3 * sizeOfIntArray(positionCount) + 3 * sizeOfLongArray(positionCount)
                + sizeOfObjectArray(channelCount) + Page.getInstanceSizeInBytes(channelCount);
        Batch selected = input;
        if (remainingUnfilteredBatches > 0) {
            // The bound only saves work and memory, so the heap can take the rows
            // after it
            remainingUnfilteredBatches--;
        }
        else if (threshold != null && threshold.isBounded()) {
            // Drop the rows after the bound. A batch with none left loads only its
            // first sort key, so reserve the scratch before loading that key. The
            // filter and the comparison use their prefixes and pages in turn, so
            // they share one charge. Up to four lists of the kept rows live through
            // the comparison: the selection, and its positions in the reader's
            // original rows, in the rows the reader last accepted, and in the rows
            // of a computed key. Selections made after a computed key can add more,
            // which are not charged.
            scratch += 4 * sizeOfIntArray(positionCount);
            storage.reserve(addExact(builder.getEstimatedSizeInBytes(), scratch));
            selected = input.select(threshold.select(input.block(sortChannels[0])));
            if (selected.positionCount() == positionCount) {
                remainingUnfilteredBatches = filterPause;
                filterPause = Math.min(2 * filterPause, MAX_FILTER_PAUSE);
            }
            else {
                filterPause = MIN_FILTER_PAUSE;
            }
            if (selected.positionCount() == 0) {
                storage.set(builder.getEstimatedSizeInBytes());
                context.waitForMemory();
                return true;
            }
        }

        // A batch the filter narrowed is a list of rows, never a stable page
        Page stable = selected.stablePage();
        if (stable != null) {
            // Reserve the transient per-page work arrays, then pass a private
            // page shell so in-place compaction cannot mutate the producer's page.
            long pageScratch = 2 * sizeOfIntArray(positionCount) + 2 * sizeOfLongArray(positionCount)
                    + Page.getInstanceSizeInBytes(channelCount);
            storage.reserve(addExact(builder.getEstimatedSizeInBytes(), pageScratch));
            verify(builder.processPage(stable.getColumns(channels)).process());
            tightenThreshold();
            storage.set(builder.getEstimatedSizeInBytes());
            context.waitForMemory();
            return true;
        }

        // Reserve the scratch before loading a key
        storage.reserve(builder.getEstimatedSizeInBytes() + scratch);
        // No grouping, so the work always completes in one call.
        verify(processBorrowed(selected, selected != input, scratch));
        tightenThreshold();
        // Release the scratch and the keys. Heap and row ID growth, and
        // compaction of earlier pages, are measured only after they happen.
        storage.set(builder.getEstimatedSizeInBytes());
        context.waitForMemory();
        return true;
    }

    private void tightenThreshold()
    {
        if (threshold == null) {
            return;
        }
        Block lastRowFirstKey = builder.findLastValueIfFull(sortChannels[0]);
        if (lastRowFirstKey != null) {
            threshold.tighten(lastRowFirstKey);
        }
    }

    // Only this call references the keys, so the final wait does not retain them.
    private boolean processBorrowed(Batch input, boolean narrowed, long scratch)
    {
        int positionCount = input.positionCount();
        Block[] blocks = new Block[channelCount];
        Arrays.fill(blocks, RunLengthEncodedBlock.create(PLACEHOLDER, positionCount));
        Block[] keys = input.blocks(sortChannels);
        for (int key = 0; key < sortChannels.length; key++) {
            blocks[sortChannels[key]] = keys[key];
        }
        return builder.processBorrowedPage(new Page(positionCount, blocks), survivors -> shareRows(detach(input, narrowed, blocks, survivors, scratch))).process();
    }

    private Page detach(Batch input, boolean narrowed, Block[] blocks, int[] survivors, long scratch)
    {
        // This is the last use of the page, so a reader that accepts the rows
        // that entered the heap decodes the other columns only for them. The
        // copy is reserved once at its retained size before the heap keeps it.
        // Variable width values can make it large, and it is allocated first.
        long liveBytes = builder.getEstimatedSizeInBytes() + scratch;
        boolean allSurvive = survivors.length == input.positionCount();
        if (allSurvive && !narrowed) {
            // The reader cannot narrow to rows it already delivered.
            return input.retainFinalCopy(storage, liveBytes).page();
        }
        // A reader that accepts the survivors stops charging the keys, but the
        // heap references them until it installs the copy. Charge them from
        // here until the heap is measured again, without waiting or lowering
        // the reservation. A reader that refuses still charges them too.
        liveBytes = addExact(liveBytes, keyBytes(blocks));
        if (liveBytes > storage.bytes()) {
            storage.set(liveBytes);
        }
        // When all survive, keep the batch, so that computed keys are not
        // computed again. The reader is still offered the rows the filter kept.
        Batch kept = allSurvive ? input : input.select(positionsList(survivors, 0, survivors.length));
        return kept.retainFinalCopy(storage, liveBytes).page();
    }

    // Only a borrowed page reports which of its rows entered the heap, so a
    // stable page lowers the bound only through a full heap.
    private Page shareRows(Page rows)
    {
        if (threshold != null) {
            threshold.addKeys(rows.getBlock(sortChannels[0]));
        }
        return rows;
    }

    // Sort channels can share a block, so count each one once. Views of
    // value blocks over the same rows can share one copy of their positions,
    // so count a shared copy once too. Other parts that keys share, such as a
    // key that is the dictionary of another, are counted with each key.
    private long keyBytes(Block[] blocks)
    {
        long bytes = 0;
        for (int key = 0; key < sortChannels.length; key++) {
            Block block = blocks[sortChannels[key]];
            boolean counted = false;
            long sharedIds = 0;
            for (int earlier = 0; earlier < key && !counted; earlier++) {
                Block other = blocks[sortChannels[earlier]];
                counted = other == block;
                if (other instanceof DictionaryBlock first && block instanceof DictionaryBlock view && first.getRawIds() == view.getRawIds()) {
                    sharedIds = sizeOf(view.getRawIds());
                }
            }
            if (!counted) {
                bytes = addExact(bytes, block.getRetainedSizeInBytes() - sharedIds);
            }
        }
        return bytes;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        if (builder == null) {
            return;
        }
        try {
            var pages = builder.buildResult();
            storage.set(builder.getEstimatedSizeInBytes());
            context.waitForMemory();
            while (true) {
                context.checkpoint();
                if (!pages.hasNext()) {
                    return;
                }
                Page page = pages.next();
                // The iterator dereferences rows and resets its output builder.
                // Charge the independent result through the synchronous emit.
                storage.set(builder.getEstimatedSizeInBytes());
                if (!context.emitOwned(output, page)) {
                    return;
                }
            }
        }
        finally {
            builder = null;
            storage.release();
        }
    }

    @Override
    public void close()
    {
        builder = null;
        memory.close();
    }
}
