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
package io.trino.operator.aggregation.state;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.trino.spi.function.GroupedAccumulatorState;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.FixedSizeRecords.MAX_SLAB_BYTES;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

/**
 * Places one or more flat states in one {@link FlatStateRows} row: the wide parts of all
 * states first, then their narrow parts (see {@link FlatStateFactory}), each in the order the
 * states are given, so the 1-byte null flags and booleans of different states share bytes
 * instead of each padding its state to 8 bytes. Rows and parts are packed without padding, and
 * the row accessors allow unaligned offsets, so a group costs about the bytes of the states'
 * separate arrays, and flat state does not shrink how many groups a memory-limited partial
 * aggregation holds before it flushes. A field that is almost always zero, such as the overflow
 * counter of a decimal sum, stays out of the row, as it stays out of the per-field state until
 * it is first set to a non-zero value. An {@code InOut} over a value kept as a Java object, such
 * as a long decimal or long timestamp, holds the value's flat bytes in the row, where the
 * per-field estimate counts only a reference and leaves uncounted the object it points to, so
 * flat state raises the estimate for such a state while lowering its real memory. Those bytes
 * are the one exception to packing without padding: they take whole 8-byte fields, so a 12-byte
 * long timestamp takes 16 bytes.
 */
public final class FlatAggregationStateLayout
{
    private final List<FlatStateFactory<?>> states;
    private final int[] wideOffsets;
    private final int[] narrowOffsets;
    private final byte[] initialRow;

    private FlatAggregationStateLayout(List<FlatStateFactory<?>> states, int[] wideOffsets, int[] narrowOffsets, byte[] initialRow)
    {
        this.states = ImmutableList.copyOf(requireNonNull(states, "states is null"));
        this.wideOffsets = requireNonNull(wideOffsets, "wideOffsets is null");
        this.narrowOffsets = requireNonNull(narrowOffsets, "narrowOffsets is null");
        this.initialRow = requireNonNull(initialRow, "initialRow is null");
    }

    /**
     * Lays out the states in one row, or returns empty if the row would be larger than a slab, since
     * every slab of such rows would be a humongous allocation.
     */
    public static Optional<FlatAggregationStateLayout> create(List<FlatStateFactory<?>> states)
    {
        requireNonNull(states, "states is null");
        int[] wideOffsets = new int[states.size()];
        int[] narrowOffsets = new int[states.size()];

        long offset = 0;
        for (int index = 0; index < states.size(); index++) {
            wideOffsets[index] = (int) offset;
            offset += states.get(index).wideWidth();
            if (offset > MAX_SLAB_BYTES) {
                return Optional.empty();
            }
        }
        for (int index = 0; index < states.size(); index++) {
            narrowOffsets[index] = (int) offset;
            offset += states.get(index).narrowWidth();
            if (offset > MAX_SLAB_BYTES) {
                return Optional.empty();
            }
        }

        // the records reject an empty row, which states with no fields in the row would give
        byte[] initialRow = new byte[(int) max(1, offset)];
        for (int index = 0; index < states.size(); index++) {
            states.get(index).writeInitialValues(initialRow, wideOffsets[index], narrowOffsets[index]);
        }
        return Optional.of(new FlatAggregationStateLayout(states, wideOffsets, narrowOffsets, initialRow));
    }

    @VisibleForTesting
    public int rowSize()
    {
        return initialRow.length;
    }

    /**
     * Returns where each state is in the row, in the order of the list given to {@link #create}.
     */
    public List<StatePlacement> placements()
    {
        ImmutableList.Builder<StatePlacement> placements = ImmutableList.builderWithExpectedSize(states.size());
        for (int index = 0; index < states.size(); index++) {
            placements.add(new StatePlacement(states.get(index), wideOffsets[index], narrowOffsets[index]));
        }
        return placements.build();
    }

    /**
     * Creates empty rows, each new row holding the initial value of every state.
     */
    public FlatStateRows createRows()
    {
        return new FlatStateRows(initialRow);
    }

    /**
     * Creates every state over {@code rows}, rows from {@link #createRows}, in the
     * order of the list given to {@link #create}.
     */
    public List<GroupedAccumulatorState> createStates(FlatStateRows rows)
    {
        requireNonNull(rows, "rows is null");
        checkArgument(rows.rowSize() == initialRow.length, "rows have %s bytes per row, but the layout has %s", rows.rowSize(), initialRow.length);
        ImmutableList.Builder<GroupedAccumulatorState> flatStates = ImmutableList.builderWithExpectedSize(states.size());
        for (int index = 0; index < states.size(); index++) {
            flatStates.add(states.get(index).createGroupedFlatState(rows, wideOffsets[index], narrowOffsets[index]));
        }
        return flatStates.build();
    }

    /**
     * Where a state is in the row: the offsets of its wide and narrow parts. Equal placements have
     * the same state factory at the same offsets, so views generated for them are interchangeable.
     */
    public record StatePlacement(FlatStateFactory<?> factory, int wideOffset, int narrowOffset)
    {
        public StatePlacement
        {
            requireNonNull(factory, "factory is null");
            checkArgument(wideOffset >= 0, "wideOffset is negative: %s", wideOffset);
            checkArgument(narrowOffset >= 0, "narrowOffset is negative: %s", narrowOffset);
        }

        /**
         * Generates a view class of the state at this placement, and returns its constructor (see
         * {@link FlatStateFactory#generateViewConstructor}).
         */
        public MethodHandle generateViewConstructor()
        {
            return factory.generateViewConstructor(this);
        }
    }
}
