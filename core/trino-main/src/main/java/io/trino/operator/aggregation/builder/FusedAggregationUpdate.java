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
package io.trino.operator.aggregation.builder;

import com.google.common.collect.ImmutableList;
import io.trino.operator.aggregation.AggregationMask;
import io.trino.operator.aggregation.GroupedAggregator.PageInput;
import io.trino.operator.aggregation.GroupedAggregator.RawInput;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler.Batch;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler.CompiledFusedUpdate;
import io.trino.operator.aggregation.state.FlatStateRows;
import io.trino.spi.block.Block;
import io.trino.spi.function.GroupedAccumulatorState;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.util.Objects.requireNonNull;

/**
 * Adds raw input to aggregations whose flat states are updated together by the generated loops of
 * a {@link CompiledFusedUpdate}, two loops per batch of aggregations. Each aggregation selects its
 * arguments and positions as it does on its own, so a fused update adds exactly the positions the
 * aggregations would.
 */
final class FusedAggregationUpdate
{
    private final FlatStateRows rows;
    // the update's members, as indexes of the page inputs it fuses
    private final List<Integer> memberIndexes;
    // the indexes of the page inputs that are not members, in order
    private final int[] otherIndexes;
    private final List<BatchUpdate> batches;

    /**
     * @param inputCount the number of inputs given to {@link #fuse}
     * @param memberIndexes the indexes of the members' raw inputs in the inputs given to
     *         {@link #fuse}, in member order
     * @param owners the flat states of each member, in the order its input function takes them,
     *         which keep any field a view reads outside the row
     */
    FusedAggregationUpdate(CompiledFusedUpdate update, FlatStateRows rows, int inputCount, List<Integer> memberIndexes, List<List<GroupedAccumulatorState>> owners)
    {
        this.rows = requireNonNull(rows, "rows is null");
        this.memberIndexes = ImmutableList.copyOf(requireNonNull(memberIndexes, "memberIndexes is null"));
        this.otherIndexes = IntStream.range(0, inputCount)
                .filter(input -> !this.memberIndexes.contains(input))
                .toArray();
        int memberCount = update.batches().stream().mapToInt(batch -> batch.members().size()).sum();
        checkArgument(memberCount == this.memberIndexes.size(), "update compiled for %s members, got %s member indexes", memberCount, this.memberIndexes.size());
        checkArgument(owners.size() == this.memberIndexes.size(), "expected the states of %s members, got %s", this.memberIndexes.size(), owners.size());
        // the loops bake in the row addressing
        checkArgument(update.rowSize() == rows.rowSize(), "update compiled for rows of %s bytes, rows have %s", update.rowSize(), rows.rowSize());

        ImmutableList.Builder<BatchUpdate> batches = ImmutableList.builder();
        for (Batch batch : update.batches()) {
            GroupedAccumulatorState[] batchOwners = batch.members().stream()
                    .flatMap(member -> owners.get(member).stream())
                    .toArray(GroupedAccumulatorState[]::new);
            batches.add(new BatchUpdate(batch, batchOwners));
        }
        this.batches = batches.build();
    }

    /**
     * Returns the members of each batch, as indexes of the page inputs the update fuses.
     */
    List<List<Integer>> batches()
    {
        return batches.stream()
                .map(batch -> batch.batch.members().stream()
                        .map(memberIndexes::get)
                        .collect(toImmutableList()))
                .collect(toImmutableList());
    }

    long getRetainedSizeInBytes()
    {
        long size = 0;
        for (BatchUpdate batch : batches) {
            size += sizeOf(batch.selection);
        }
        return size;
    }

    /**
     * Returns a new array of a page's prepared inputs for the aggregations over the flat rows: one
     * input, first, that adds the members' raw inputs together, then the other inputs in order.
     * The fused input is valid until the next call.
     */
    PageInput[] fuse(PageInput[] pageInputs, int positionCount)
    {
        RawInput[] memberInputs = new RawInput[memberIndexes.size()];
        for (int member = 0; member < memberInputs.length; member++) {
            // the members take raw input
            memberInputs[member] = (RawInput) pageInputs[memberIndexes.get(member)];
        }

        PageInput[] fusedInputs = new PageInput[otherIndexes.length + 1];
        fusedInputs[0] = fuseMembers(memberInputs, positionCount);
        for (int other = 0; other < otherIndexes.length; other++) {
            fusedInputs[other + 1] = pageInputs[otherIndexes[other]];
        }
        return fusedInputs;
    }

    private PageInput fuseMembers(RawInput[] memberInputs, int positionCount)
    {
        List<BatchInput> batchInputs = new ArrayList<>(batches.size());
        for (BatchUpdate batch : batches) {
            batch.prepareInput(memberInputs, positionCount).ifPresent(batchInputs::add);
        }
        if (batchInputs.isEmpty()) {
            return (_, _, _) -> {};
        }

        return (groupIds, fromPosition, toPosition) -> {
            // preparing each aggregation's input grew the rows, so the slabs stay put for the page
            byte[][] slabs = rows.records().slabs();
            for (BatchInput input : batchInputs) {
                try {
                    input.loop().invokeExact(slabs, groupIds, fromPosition, toPosition, input.arguments(), input.selection(), input.owners());
                }
                catch (Throwable e) {
                    throwIfUnchecked(e);
                    throw new RuntimeException(e);
                }
            }
        };
    }

    // a batch's loop for the page, and its arguments; the selection is null for the loop over every position
    private record BatchInput(MethodHandle loop, Block[] arguments, byte[] selection, GroupedAccumulatorState[] owners) {}

    private static final class BatchUpdate
    {
        private final Batch batch;
        private final int argumentCount;
        private final GroupedAccumulatorState[] owners;
        // one byte per position, with the bit of each member that adds the position
        private byte[] selection = new byte[0];

        private BatchUpdate(Batch batch, GroupedAccumulatorState[] owners)
        {
            this.batch = batch;
            this.argumentCount = batch.argumentCounts().stream().mapToInt(Integer::intValue).sum();
            this.owners = owners;
        }

        /**
         * Returns the batch's loop and arguments for the page, or empty if no member adds a position.
         */
        private Optional<BatchInput> prepareInput(RawInput[] memberInputs, int positionCount)
        {
            List<Integer> members = batch.members();
            boolean selectNone = true;
            boolean selectAll = true;
            Block[] arguments = new Block[argumentCount];
            int argument = 0;
            for (int i = 0; i < members.size(); i++) {
                RawInput input = memberInputs[members.get(i)];
                selectNone &= input.mask().isSelectNone();
                selectAll &= input.mask().isSelectAll();
                // like the accumulator, the input function takes the leading argument channels
                for (int channel = 0; channel < batch.argumentCounts().get(i); channel++) {
                    arguments[argument] = input.arguments().getBlock(channel);
                    argument++;
                }
            }
            if (selectNone) {
                return Optional.empty();
            }
            if (selectAll) {
                return Optional.of(new BatchInput(batch.allPositions(), arguments, null, owners));
            }
            return Optional.of(new BatchInput(batch.selectedPositions(), arguments, select(memberInputs, positionCount), owners));
        }

        private byte[] select(RawInput[] memberInputs, int positionCount)
        {
            List<Integer> members = batch.members();
            // the members that select every position set their bits in one fill
            byte selectAllBits = 0;
            for (int i = 0; i < members.size(); i++) {
                if (memberInputs[members.get(i)].mask().isSelectAll()) {
                    selectAllBits |= (byte) (1 << i);
                }
            }
            if (selection.length < positionCount) {
                selection = new byte[positionCount];
            }
            Arrays.fill(selection, 0, positionCount, selectAllBits);

            for (int i = 0; i < members.size(); i++) {
                AggregationMask mask = memberInputs[members.get(i)].mask();
                if (!mask.isSelectAll()) {
                    byte bit = (byte) (1 << i);
                    int[] selectedPositions = mask.getSelectedPositions();
                    for (int index = 0; index < mask.getSelectedPositionCount(); index++) {
                        selection[selectedPositions[index]] |= bit;
                    }
                }
            }
            return selection;
        }
    }
}
