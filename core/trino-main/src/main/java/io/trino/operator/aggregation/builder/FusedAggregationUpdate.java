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
import io.trino.operator.aggregation.GroupedAggregator.PageInput;
import io.trino.operator.aggregation.GroupedAggregator.RawInput;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler.Batch;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler.CompiledFusedUpdate;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler.Loops;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler.Member;
import io.trino.operator.aggregation.state.FlatStateRows;
import io.trino.spi.block.Block;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.GroupedAccumulatorState;
import jakarta.annotation.Nullable;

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
import static io.trino.operator.aggregation.builder.FusedBatchPlanner.planBatches;
import static java.util.Objects.requireNonNull;

/**
 * Adds raw input to aggregations whose flat states are updated by the generated loops of
 * a {@link CompiledFusedUpdate}. Each aggregation selects its arguments and positions as it does on
 * its own, so a fused update adds exactly the positions the aggregations would. On each page, an
 * aggregation fuses only if it selects every position, and a batch runs one of its loops only if
 * all of its members fuse or at least two do; the members that do not fuse add their own inputs.
 * The loops are generated on the first page that can fuse, so aggregations whose pages never fuse
 * compile nothing.
 */
final class FusedAggregationUpdate
{
    private final FusedAggregationCompiler compiler;
    private final FlatStateRows rows;
    // the update's members, as indexes of the page inputs it fuses
    private final List<Integer> memberIndexes;
    // the indexes of the page inputs that are not members, in order
    private final int[] otherIndexes;
    private final List<Member> members;
    private final List<List<GroupedAccumulatorState>> owners;
    // the members of each batch, as indexes of the page inputs, for the check of each page; the
    // compiler plans the same batches
    private final int[][] plannedBatchInputs;

    // null until the first page that can fuse generates the loops, and empty if they could not be
    // generated, so the members always add their own inputs
    @Nullable
    private List<BatchUpdate> batchUpdates;

    /**
     * @param compiler generates the loops on the first page that can fuse
     * @param inputCount the number of inputs given to {@link #fuse}
     * @param memberIndexes the indexes of the members' raw inputs in the inputs given to
     *         {@link #fuse}, in member order
     * @param members the members, whose states are in {@code rows}
     * @param owners the flat states of each member, in the order its input function takes them,
     *         which keep any field a view reads outside the row
     */
    FusedAggregationUpdate(
            FusedAggregationCompiler compiler,
            FlatStateRows rows,
            int inputCount,
            List<Integer> memberIndexes,
            List<Member> members,
            List<List<GroupedAccumulatorState>> owners)
    {
        this.compiler = requireNonNull(compiler, "compiler is null");
        this.rows = requireNonNull(rows, "rows is null");
        this.memberIndexes = ImmutableList.copyOf(requireNonNull(memberIndexes, "memberIndexes is null"));
        this.otherIndexes = IntStream.range(0, inputCount)
                .filter(input -> !this.memberIndexes.contains(input))
                .toArray();
        this.members = ImmutableList.copyOf(requireNonNull(members, "members is null"));
        this.owners = ImmutableList.copyOf(requireNonNull(owners, "owners is null"));
        checkArgument(this.members.size() == this.memberIndexes.size(), "expected %s members, got %s member indexes", this.members.size(), this.memberIndexes.size());
        checkArgument(this.owners.size() == this.memberIndexes.size(), "expected the states of %s members, got %s", this.memberIndexes.size(), this.owners.size());
        this.plannedBatchInputs = planBatches(this.members).stream()
                .map(batch -> batch.stream()
                        .mapToInt(this.memberIndexes::get)
                        .toArray())
                .toArray(int[][]::new);
    }

    /**
     * Returns the members of each batch, as indexes of the page inputs the update fuses.
     */
    List<List<Integer>> batches()
    {
        return Arrays.stream(plannedBatchInputs)
                .map(batch -> Arrays.stream(batch).boxed().collect(toImmutableList()))
                .collect(toImmutableList());
    }

    long getRetainedSizeInBytes()
    {
        long size = 0;
        if (batchUpdates != null) {
            for (BatchUpdate batch : batchUpdates) {
                size += sizeOf(batch.selection);
            }
        }
        return size;
    }

    /**
     * Returns whether {@link #fuse} runs the loop of at least one batch on the page. Always false
     * once the loops could not be generated.
     */
    boolean canFuse(PageInput[] pageInputs)
    {
        if (batchUpdates != null && batchUpdates.isEmpty()) {
            return false;
        }
        for (int[] batch : plannedBatchInputs) {
            int fusedCount = 0;
            for (int input : batch) {
                if (((RawInput) pageInputs[input]).mask().isSelectAll()) {
                    fusedCount++;
                }
            }
            if (runsLoop(fusedCount, batch.length)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns a new array of a page's prepared inputs for the aggregations over the flat rows, or empty
     * if no batch runs a loop on the page or the loops could not be generated. A member fuses only if
     * it selects every position of the page, and a batch runs a loop only if all of its members fuse
     * or at least two do. The array holds one input, first, that runs those loops, then the other
     * inputs in order, then the raw inputs of the members that do not fuse, in member order. The
     * fused input is valid until the next call. The first call generates the loops, so callers make
     * it only for a page on which {@link #canFuse} returns true.
     */
    Optional<PageInput[]> fuse(PageInput[] pageInputs, int positionCount)
    {
        if (batchUpdates == null) {
            batchUpdates = compile();
        }
        RawInput[] memberInputs = new RawInput[memberIndexes.size()];
        boolean[] fused = new boolean[memberInputs.length];
        for (int member = 0; member < memberInputs.length; member++) {
            // the members take raw input
            memberInputs[member] = (RawInput) pageInputs[memberIndexes.get(member)];
            // fused, a member that skips scattered positions measured slower than on its own input whenever it
            // selected up to 90% of the positions, and about level at 95%: the gaps make the per-position
            // selection test mispredict, so a member fuses only if it selects every position
            fused[member] = memberInputs[member].mask().isSelectAll();
        }

        List<BatchInput> batchInputs = new ArrayList<>(batchUpdates.size());
        for (BatchUpdate batch : batchUpdates) {
            batch.prepareInput(memberInputs, fused, positionCount).ifPresent(batchInputs::add);
        }
        if (batchInputs.isEmpty()) {
            return Optional.empty();
        }

        int ownInputCount = 0;
        for (boolean memberFused : fused) {
            if (!memberFused) {
                ownInputCount++;
            }
        }
        PageInput[] fusedInputs = new PageInput[1 + otherIndexes.length + ownInputCount];
        fusedInputs[0] = fusedInput(batchInputs);
        int input = 1;
        for (int other : otherIndexes) {
            fusedInputs[input] = pageInputs[other];
            input++;
        }
        for (int member = 0; member < memberInputs.length; member++) {
            if (!fused[member]) {
                fusedInputs[input] = memberInputs[member];
                input++;
            }
        }
        return Optional.of(fusedInputs);
    }

    private List<BatchUpdate> compile()
    {
        Optional<CompiledFusedUpdate> update = compiler.compile(rows.rowSize(), members);
        if (update.isEmpty()) {
            // the compiler logged the error and caches the fallback
            return ImmutableList.of();
        }
        ImmutableList.Builder<BatchUpdate> batchUpdates = ImmutableList.builder();
        for (Batch batch : update.get().batches()) {
            GroupedAccumulatorState[] batchOwners = batch.members().stream()
                    .flatMap(member -> owners.get(member).stream())
                    .toArray(GroupedAccumulatorState[]::new);
            batchUpdates.add(new BatchUpdate(batch, batchOwners));
        }
        return batchUpdates.build();
    }

    // a batch runs a loop only if all of its members fuse or at least two do
    private static boolean runsLoop(int fusedCount, int memberCount)
    {
        return fusedCount == memberCount || fusedCount >= 2;
    }

    private PageInput fusedInput(List<BatchInput> batchInputs)
    {
        return (groupIds, fromPosition, toPosition) -> {
            // preparing each aggregation's input grew the rows, so the slabs stay put for the page
            byte[][] slabs = rows.records().slabs();
            for (BatchInput input : batchInputs) {
                try {
                    // a loop can return before toPosition (see FusedAggregationCompiler)
                    int position = fromPosition;
                    while (position < toPosition) {
                        position = (int) input.loop().invokeExact(slabs, groupIds, position, toPosition, input.arguments(), input.selection(), input.owners());
                    }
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
         * Returns the batch's loop and arguments for the page: the loop over every position when all of
         * its members fuse, or the loop over the selected positions when at least two do. Otherwise,
         * clears the fused flags of the batch's members, which add their own inputs, and returns empty:
         * a lone fused member gains nothing from the loop over the selected positions, which would
         * test its bit at each position.
         */
        private Optional<BatchInput> prepareInput(RawInput[] memberInputs, boolean[] fused, int positionCount)
        {
            List<Integer> members = batch.members();
            int fusedCount = 0;
            for (int member : members) {
                if (fused[member]) {
                    fusedCount++;
                }
            }
            if (!runsLoop(fusedCount, members.size())) {
                for (int member : members) {
                    fused[member] = false;
                }
                return Optional.empty();
            }

            // every loop takes the arguments of every member, including those that add their own inputs, and
            // the loops for value blocks cast each argument, so an encoded argument of any member selects the
            // loops for encoded pages
            Block[] arguments = new Block[argumentCount];
            boolean encoded = false;
            int argument = 0;
            for (int i = 0; i < members.size(); i++) {
                RawInput input = memberInputs[members.get(i)];
                // like the accumulator, the input function takes the leading argument channels
                for (int channel = 0; channel < batch.argumentCounts().get(i); channel++) {
                    arguments[argument] = input.arguments().getBlock(channel);
                    encoded |= !(arguments[argument] instanceof ValueBlock);
                    argument++;
                }
            }
            Loops loops = encoded ? batch.encodedLoops() : batch.valueLoops();
            if (fusedCount == members.size()) {
                return Optional.of(new BatchInput(loops.allPositions(), arguments, null, owners));
            }
            // the loop over every position would add the positions of the members that add their own inputs
            return Optional.of(new BatchInput(loops.selectedPositions(), arguments, select(fused, positionCount), owners));
        }

        // a fused member selects every position, so each position has the bits of the fused members,
        // and the bits of the members that add their own inputs stay clear; the loop still reads a byte
        // per position, so the fill repeats the same bits
        private byte[] select(boolean[] fused, int positionCount)
        {
            List<Integer> members = batch.members();
            byte fusedBits = 0;
            for (int i = 0; i < members.size(); i++) {
                if (fused[members.get(i)]) {
                    fusedBits |= (byte) (1 << i);
                }
            }
            if (selection.length < positionCount) {
                selection = new byte[positionCount];
            }
            Arrays.fill(selection, 0, positionCount, fusedBits);
            return selection;
        }
    }
}
