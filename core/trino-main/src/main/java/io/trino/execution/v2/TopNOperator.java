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
        return new OperatorFactory(operatorId, planNodeId, TopNOperator.class.getSimpleName(), context -> new TopNOperator(context, sourceTypes, keys, count, ordering));
    }

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation storage;
    private final int channelCount;
    private final int[] sortChannels;
    private final Supplier<GroupedTopNRowNumberBuilder> builderFactory;

    @Nullable
    private GroupedTopNRowNumberBuilder builder;

    private TopNOperator(ExecutionContext context, List<Type> types, int[] sortChannels, int count, PageOrdering ordering)
    {
        this.context = context;
        memory = OperatorMemory.create(context);
        storage = memory.allocate("TopN");
        channelCount = types.size();
        this.sortChannels = sortChannels;
        builderFactory = () -> new GroupedTopNRowNumberBuilder(types, ordering, count, false, new int[0], new NoChannelGroupByHash());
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

        Page stable = input.stablePage();
        if (stable != null) {
            // Reserve the transient per-page work arrays, then pass a private
            // page shell so in-place compaction cannot mutate the producer's page.
            long scratch = 2 * sizeOfIntArray(positionCount) + 2 * sizeOfLongArray(positionCount)
                    + Page.getInstanceSizeInBytes(channelCount);
            storage.reserve(addExact(builder.getEstimatedSizeInBytes(), scratch));
            verify(builder.processPage(privatePage(stable)).process());
            storage.set(builder.getEstimatedSizeInBytes());
            context.waitForMemory();
            return true;
        }

        // Before loading a key, reserve the scratch that grows with the page
        // even if the heap rejects it: group IDs, sort key prefixes, the row
        // IDs of a page that enters the heap, and the comparison page and its
        // block arrays. Include the positions and row IDs that index and copy
        // survivors, as if every row survives.
        long scratch = 3 * sizeOfIntArray(positionCount) + 3 * sizeOfLongArray(positionCount)
                + sizeOfObjectArray(channelCount) + Page.getInstanceSizeInBytes(channelCount);
        storage.reserve(builder.getEstimatedSizeInBytes() + scratch);
        // No grouping, so the work always completes in one call.
        verify(compare(input, scratch));
        // Release the scratch and the keys. Heap and row ID growth, and
        // compaction of earlier pages, are measured only after they happen.
        storage.set(builder.getEstimatedSizeInBytes());
        context.waitForMemory();
        return true;
    }

    private static Page privatePage(Page page)
    {
        int channels = page.getChannelCount();
        Block[] blocks = new Block[channels];
        for (int i = 0; i < channels; i++) {
            blocks[i] = page.getBlock(i);
        }
        return new Page(page.getPositionCount(), blocks);
    }

    // Only this call references the keys, so the final wait does not retain them.
    private boolean compare(Batch input, long scratch)
    {
        int positionCount = input.positionCount();
        Block[] blocks = new Block[channelCount];
        Arrays.fill(blocks, RunLengthEncodedBlock.create(PLACEHOLDER, positionCount));
        Block[] keys = input.blocks(sortChannels);
        for (int key = 0; key < sortChannels.length; key++) {
            blocks[sortChannels[key]] = keys[key];
        }
        return builder.processBorrowedPage(new Page(positionCount, blocks), survivors -> detach(input, blocks, survivors, scratch)).process();
    }

    private Page detach(Batch input, Block[] blocks, int[] survivors, long scratch)
    {
        // This is the last use of the page, so a reader that accepts the rows
        // that entered the heap decodes the other columns only for them. The
        // copy is reserved once at its retained size before the heap keeps it.
        // Variable width values can make it large, and it is allocated first.
        long liveBytes = builder.getEstimatedSizeInBytes() + scratch;
        if (survivors.length == input.positionCount()) {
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
        return input.select(positionsList(survivors, 0, survivors.length)).retainFinalCopy(storage, liveBytes).page();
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
