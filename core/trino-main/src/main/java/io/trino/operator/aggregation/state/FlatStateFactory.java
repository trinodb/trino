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

import com.google.common.collect.ImmutableList;
import io.trino.operator.aggregation.state.FlatAggregationStateLayout.StatePlacement;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateFactory;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.function.InOut;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

/**
 * Factory for a state whose fields are all fixed-width, so its grouped form can also live in a
 * shared {@link FlatStateRows} row. Single and per-field grouped states come from the
 * delegate factory; the flat class is generated on first use, and a view of the state at a
 * placement in a row is generated on request, for states that have views.
 * <p>
 * In a flat row the state has a wide part holding its 8-byte fields and a narrow part holding
 * the rest, each placed independently by {@link FlatAggregationStateLayout}. Both parts are
 * packed without padding.
 */
public final class FlatStateFactory<T extends AccumulatorState>
        implements AccumulatorStateFactory<T>
{
    private final AccumulatorStateFactory<T> delegate;
    private final List<FlatStateField> fields;
    private final int wideWidth;
    private final int narrowWidth;
    // (FlatStateRows, int, int)GroupedAccumulatorState
    private final Supplier<MethodHandle> flatStateConstructor;
    // see generateView
    private final Optional<Function<StatePlacement, ViewClass>> viewGenerator;

    /**
     * @param flatStateConstructor the constructor of the flat class generated for
     *         {@code fields}, memoized so every factory of the state shares one class
     * @param viewGenerator generates a view class for a placement of the state in a row (see
     *         {@link #generateView}), or empty if the state has no views
     */
    FlatStateFactory(
            AccumulatorStateFactory<T> delegate,
            List<FlatStateField> fields,
            Supplier<MethodHandle> flatStateConstructor,
            Optional<Function<StatePlacement, ViewClass>> viewGenerator)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.fields = ImmutableList.copyOf(requireNonNull(fields, "fields is null"));
        this.flatStateConstructor = requireNonNull(flatStateConstructor, "flatStateConstructor is null");
        this.viewGenerator = requireNonNull(viewGenerator, "viewGenerator is null");

        int wideWidth = 0;
        int narrowWidth = 0;
        for (FlatStateField field : this.fields) {
            if (field.wide()) {
                wideWidth = max(wideWidth, field.end());
            }
            else {
                narrowWidth = max(narrowWidth, field.end());
            }
        }
        this.wideWidth = wideWidth;
        this.narrowWidth = narrowWidth;
    }

    @Override
    public T createSingleState()
    {
        return delegate.createSingleState();
    }

    @Override
    public T createGroupedState()
    {
        return delegate.createGroupedState();
    }

    /**
     * Returns the number of fields in the row, which leaves out any field kept outside it.
     */
    public int rowFieldCount()
    {
        return fields.size();
    }

    /**
     * Returns the number of bytes of the wide part, a multiple of 8.
     */
    int wideWidth()
    {
        return wideWidth;
    }

    /**
     * Returns the number of bytes of the narrow part.
     */
    int narrowWidth()
    {
        return narrowWidth;
    }

    /**
     * Writes the initial value of every field into {@code row}, with the parts starting at the given offsets.
     */
    void writeInitialValues(byte[] row, int wideOffset, int narrowOffset)
    {
        for (FlatStateField field : fields) {
            field.writeInitialValue(row, wideOffset, narrowOffset);
        }
    }

    /**
     * Creates a grouped state over each row of {@code rows}, with its wide part {@code wideOffset}
     * bytes and its narrow part {@code narrowOffset} bytes into the row. The state does not
     * count the rows in its estimated size.
     */
    GroupedAccumulatorState createGroupedFlatState(FlatStateRows rows, int wideOffset, int narrowOffset)
    {
        requireNonNull(rows, "rows is null");
        checkArgument(wideOffset >= 0, "wideOffset is negative: %s", wideOffset);
        checkArgument(narrowOffset >= 0, "narrowOffset is negative: %s", narrowOffset);
        checkArgument((long) wideOffset + wideWidth <= rows.rowSize(), "wide part at %s does not fit in a row of %s bytes", wideOffset, rows.rowSize());
        checkArgument((long) narrowOffset + narrowWidth <= rows.rowSize(), "narrow part at %s does not fit in a row of %s bytes", narrowOffset, rows.rowSize());
        try {
            return (GroupedAccumulatorState) flatStateConstructor.get().invokeExact(rows, wideOffset, narrowOffset);
        }
        catch (Throwable e) {
            throwIfUnchecked(e);
            throw new RuntimeException(e);
        }
    }

    /**
     * Returns whether {@link #generateView} can generate views of the state. An
     * {@link InOut} state has none, and neither has a {@link ConditionallyUpdated} state.
     */
    public boolean hasViews()
    {
        return viewGenerator.isPresent();
    }

    /**
     * Generates a view class of the state at {@code placement}, a placement of this factory's state.
     * Each call generates a new class.
     */
    ViewClass generateView(StatePlacement placement)
    {
        checkArgument(placement.factory() == this, "placement is of another state: %s", placement);
        checkState(viewGenerator.isPresent(), "state has no views");
        return viewGenerator.get().apply(placement);
    }

    /**
     * A view class of the state at a placement in a row.
     *
     * @param constructor typed {@code (byte[] slab, int base, int groupId, GroupedAccumulatorState owner)AccumulatorState}:
     *         creates a view of the row {@code base} bytes into {@code slab}, which reads and writes any
     *         field kept outside the row through {@code owner}, the flat state at the same placement,
     *         moving it to group {@code groupId}
     * @param pendingAdds the fields kept outside the row that the view adds to without the owner
     */
    public record ViewClass(MethodHandle constructor, List<PendingAdd> pendingAdds)
    {
        public ViewClass
        {
            requireNonNull(constructor, "constructor is null");
            pendingAdds = ImmutableList.copyOf(requireNonNull(pendingAdds, "pendingAdds is null"));
        }
    }

    /**
     * A field kept outside the row that a view adds to through {@code void add<Field>(long)} (see
     * {@link RarelyNonZero}). The view only sums the addends, without a branch or a call, and
     * whoever created the view passes a sum other than zero on to the owner.
     *
     * @param pending typed {@code (AccumulatorState view)long}: the sum of the view's adds to the
     *         field, which the owner does not have yet
     * @param addToOwner typed {@code (GroupedAccumulatorState owner, int groupId, long addend)void}:
     *         adds to the field of group {@code groupId} through {@code owner}, moving it to that group
     */
    public record PendingAdd(MethodHandle pending, MethodHandle addToOwner)
    {
        public PendingAdd
        {
            requireNonNull(pending, "pending is null");
            requireNonNull(addToOwner, "addToOwner is null");
        }
    }
}
