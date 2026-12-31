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
package io.trino.spi.predicate;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.block.Block;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.spi.type.TypeUtils.typeHasNaN;
import static java.lang.Float.floatToRawIntBits;
import static java.util.Objects.requireNonNull;

/// A set of REAL, DOUBLE, or NUMBER values. NaN membership is independent of the
/// ordered values, so union, intersection, subtraction, and complement preserve complete membership.
/// NaN is never used as an ordered range endpoint.
public final class FloatingPointValueSet
        implements ValueSet
{
    private static final int INSTANCE_SIZE = instanceSize(FloatingPointValueSet.class);
    private static final SortedRangeSet ALL_ORDERED_DOUBLE_VALUES = SortedRangeSet.of(Range.range(DOUBLE, Double.NEGATIVE_INFINITY, true, Double.POSITIVE_INFINITY, true));
    private static final SortedRangeSet ALL_ORDERED_REAL_VALUES = SortedRangeSet.of(Range.range(
            REAL,
            (long) floatToRawIntBits(Float.NEGATIVE_INFINITY),
            true,
            (long) floatToRawIntBits(Float.POSITIVE_INFINITY),
            true));
    private static final SortedRangeSet ALL_ORDERED_NUMBER_VALUES = SortedRangeSet.of(Range.range(
            NUMBER,
            TrinoNumber.from(new TrinoNumber.Infinity(true)),
            true,
            TrinoNumber.from(new TrinoNumber.Infinity(false)),
            true));

    private final SortedRangeSet orderedValues;
    private final boolean nanAllowed;
    private final boolean allOrderedValues;
    private volatile Optional<SortedRangeSet> ranges;

    @JsonCreator
    public FloatingPointValueSet(@JsonProperty("orderedValues") SortedRangeSet orderedValues, @JsonProperty("nanAllowed") boolean nanAllowed)
    {
        this(orderedValues, nanAllowed, false);
    }

    private FloatingPointValueSet(SortedRangeSet orderedValues, boolean nanAllowed, boolean normalized)
    {
        requireNonNull(orderedValues, "orderedValues is null");
        if (!typeHasNaN(orderedValues.getType())) {
            throw new IllegalArgumentException("Type does not support NaN: " + orderedValues.getType());
        }
        SortedRangeSet orderedUniverse = allOrderedValues(orderedValues.getType());
        this.orderedValues = normalized ? orderedValues : orderedValues.intersect(orderedUniverse);
        this.nanAllowed = nanAllowed;
        this.allOrderedValues = this.orderedValues.equals(orderedUniverse);
    }

    /// Preserves the membership of the range representation: only its all-values set includes NaN.
    public static FloatingPointValueSet fromRanges(SortedRangeSet ranges)
    {
        return new FloatingPointValueSet(ranges, ranges.isAll());
    }

    public static FloatingPointValueSet copyOf(Type type, Collection<?> values)
    {
        List<Object> ordered = new ArrayList<>();
        boolean nan = false;
        for (Object value : values) {
            requireNonNull(value, "value is null");
            if (isFloatingPointNaN(type, value)) {
                nan = true;
            }
            else {
                ordered.add(value);
            }
        }
        return new FloatingPointValueSet(SortedRangeSet.of(type, ordered), nan, true);
    }

    static FloatingPointValueSet copyOf(Type type, Block values)
    {
        int[] orderedPositions = new int[values.getPositionCount()];
        int orderedCount = 0;
        for (int position = 0; position < values.getPositionCount(); position++) {
            if (!isFloatingPointNaN(type, values, position)) {
                orderedPositions[orderedCount] = position;
                orderedCount++;
            }
        }
        boolean nan = orderedCount < values.getPositionCount();
        Block ordered = nan ? values.copyPositions(orderedPositions, 0, orderedCount) : values;
        return new FloatingPointValueSet(SortedRangeSet.copyOfUnorderedValues(type, ordered), nan, true);
    }

    @Override
    public Type getType()
    {
        return orderedValues.getType();
    }

    /// Returns just the ordered members, bounded by inclusive infinities. Callers must
    /// also account for [#isNaNAllowed]. Use these bounds for ordered comparisons.
    @JsonProperty
    public SortedRangeSet getOrderedValues()
    {
        return orderedValues;
    }

    @JsonProperty("nanAllowed")
    public boolean isNaNAllowed()
    {
        return nanAllowed;
    }

    @Override
    public boolean isNone()
    {
        return orderedValues.isNone() && !nanAllowed;
    }

    @Override
    public boolean isAll()
    {
        return nanAllowed && allOrderedValues;
    }

    /// Whether every ordered value belongs to this set, independently of NaN membership.
    public boolean isAllOrderedValues()
    {
        return allOrderedValues;
    }

    @Override
    public boolean isSingleValue()
    {
        return nanAllowed ? orderedValues.isNone() : orderedValues.isSingleValue();
    }

    @Override
    public Object getSingleValue()
    {
        if (!isSingleValue()) {
            throw new IllegalStateException("Set is not a single value");
        }
        return nanAllowed ? nanValue(getType()) : orderedValues.getSingleValue();
    }

    @Override
    public boolean isDiscreteSet()
    {
        return (orderedValues.isNone() && nanAllowed) || orderedValues.isDiscreteSet();
    }

    @Override
    public List<Object> getDiscreteSet()
    {
        if (!isDiscreteSet()) {
            throw new IllegalStateException("Set is not discrete");
        }
        if (!nanAllowed) {
            return orderedValues.getDiscreteSet();
        }
        List<Object> values = new ArrayList<>(orderedValues.getRangeCount() + 1);
        values.addAll(orderedValues.getDiscreteSet());
        values.add(nanValue(getType()));
        return List.copyOf(values);
    }

    @Override
    public boolean containsValue(Object value)
    {
        requireNonNull(value, "value is null");
        return isFloatingPointNaN(getType(), value) ? nanAllowed : orderedValues.containsValue(value);
    }

    /// Returns an exact legacy range representation when one exists. Partial sets containing
    /// NaN have no such representation; use the floating-point [ValuesProcessor] callback.
    public Optional<SortedRangeSet> asRanges()
    {
        Optional<SortedRangeSet> result = ranges;
        if (result == null) {
            result = createRanges();
            ranges = result;
        }
        return result;
    }

    private Optional<SortedRangeSet> createRanges()
    {
        if (isAll()) {
            return Optional.of(SortedRangeSet.all(getType()));
        }
        if (nanAllowed) {
            return Optional.empty();
        }
        if (orderedValues.isNone() || orderedValues.isSingleValue() || allOrderedValues) {
            return Optional.of(orderedValues);
        }
        Range span = orderedValues.getSpan();
        Range full = allOrderedValues(getType()).getSpan();
        Range minimum = Range.equal(getType(), full.getLowBoundedValue());
        Range maximum = Range.equal(getType(), full.getHighBoundedValue());
        if (!span.contains(minimum) && !span.contains(maximum)) {
            return Optional.of(orderedValues);
        }
        List<Range> ranges = new ArrayList<>();
        for (Range range : orderedValues.getOrderedRanges()) {
            boolean lowUnbounded = range.contains(minimum);
            boolean highUnbounded = range.contains(maximum);
            if (range.isSingleValue()) {
                ranges.add(range);
            }
            else if (lowUnbounded) {
                ranges.add(range.isHighInclusive() ? Range.lessThanOrEqual(getType(), range.getHighBoundedValue()) : Range.lessThan(getType(), range.getHighBoundedValue()));
            }
            else if (highUnbounded) {
                ranges.add(range.isLowInclusive() ? Range.greaterThanOrEqual(getType(), range.getLowBoundedValue()) : Range.greaterThan(getType(), range.getLowBoundedValue()));
            }
            else {
                ranges.add(range);
            }
        }
        return Optional.of(SortedRangeSet.copyOf(getType(), ranges));
    }

    @Override
    public Ranges getRanges()
    {
        return asRanges().orElseThrow(() -> new IllegalStateException("NaN-containing set cannot be represented by ranges")).getRanges();
    }

    @Override
    public ValuesProcessor getValuesProcessor()
    {
        return new ValuesProcessor()
        {
            @Override
            public <T> T transform(Function<Ranges, T> ranges, Function<DiscreteValues, T> discrete, Function<AllOrNone, T> allOrNone)
            {
                return ranges.apply(getRanges());
            }

            @Override
            public <T> T transform(Function<Ranges, T> ranges, Function<DiscreteValues, T> discrete, Function<AllOrNone, T> allOrNone, Function<FloatingPointValueSet, T> floatingPoint)
            {
                return floatingPoint.apply(FloatingPointValueSet.this);
            }

            @Override
            public void consume(Consumer<Ranges> ranges, Consumer<DiscreteValues> discrete, Consumer<AllOrNone> allOrNone)
            {
                ranges.accept(getRanges());
            }

            @Override
            public void consume(Consumer<Ranges> ranges, Consumer<DiscreteValues> discrete, Consumer<AllOrNone> allOrNone, Consumer<FloatingPointValueSet> floatingPoint)
            {
                floatingPoint.accept(FloatingPointValueSet.this);
            }
        };
    }

    private FloatingPointValueSet compatible(ValueSet other)
    {
        if (!getType().equals(other.getType())) {
            throw new IllegalArgumentException("Mismatched types: " + getType() + " and " + other.getType());
        }
        if (other instanceof FloatingPointValueSet floatingPoint) {
            return floatingPoint;
        }
        return fromRanges((SortedRangeSet) other);
    }

    @Override
    public boolean contains(ValueSet other)
    {
        FloatingPointValueSet that = compatible(other);
        return (!that.nanAllowed || nanAllowed) && (allOrderedValues || orderedValues.contains(that.orderedValues));
    }

    @Override
    public boolean overlaps(ValueSet other)
    {
        FloatingPointValueSet that = compatible(other);
        return (nanAllowed && that.nanAllowed) || orderedValues.overlaps(that.orderedValues);
    }

    @Override
    public FloatingPointValueSet intersect(ValueSet other)
    {
        FloatingPointValueSet that = compatible(other);
        if (this == that || that.isAll() || isNone()) {
            return this;
        }
        if (isAll() || that.isNone()) {
            return that;
        }
        return withOrderedValues(orderedValues.intersect(that.orderedValues), nanAllowed && that.nanAllowed);
    }

    @Override
    public FloatingPointValueSet union(ValueSet other)
    {
        FloatingPointValueSet that = compatible(other);
        if (this == that || that.isNone() || isAll()) {
            return this;
        }
        if (isNone() || that.isAll()) {
            return that;
        }
        return withOrderedValues(orderedValues.union(that.orderedValues), nanAllowed || that.nanAllowed);
    }

    @Override
    public FloatingPointValueSet union(Collection<ValueSet> others)
    {
        List<SortedRangeSet> ranges = new ArrayList<>(others.size());
        boolean includeNaN = nanAllowed;
        for (ValueSet valueSet : others) {
            FloatingPointValueSet other = compatible(valueSet);
            ranges.add(other.orderedValues);
            includeNaN |= other.nanAllowed;
        }
        return withOrderedValues(orderedValues.unionRanges(ranges), includeNaN);
    }

    private FloatingPointValueSet withOrderedValues(SortedRangeSet result, boolean includeNaN)
    {
        if (result == orderedValues && includeNaN == nanAllowed) {
            return this;
        }
        return new FloatingPointValueSet(result, includeNaN, true);
    }

    static FloatingPointValueSet intersectAll(List<FloatingPointValueSet> sets)
    {
        FloatingPointValueSet first = sets.getFirst();
        boolean includeNaN = true;
        boolean orderedNone = false;
        List<SortedRangeSet> orderedSets = null;
        for (int i = 0; i < sets.size(); i++) {
            FloatingPointValueSet set = sets.get(i);
            includeNaN &= set.nanAllowed;
            if (!orderedNone) {
                if (set.orderedValues.isNone()) {
                    orderedNone = true;
                    orderedSets = null;
                }
                else if (!set.allOrderedValues) {
                    if (orderedSets == null) {
                        orderedSets = new ArrayList<>(sets.size() - i);
                    }
                    orderedSets.add(set.orderedValues);
                }
            }
            if (orderedNone && !includeNaN) {
                return new FloatingPointValueSet(SortedRangeSet.none(first.getType()), false, true);
            }
        }

        SortedRangeSet intersectedOrdered;
        if (orderedNone) {
            intersectedOrdered = SortedRangeSet.none(first.getType());
        }
        else if (orderedSets == null) {
            intersectedOrdered = allOrderedValues(first.getType());
        }
        else {
            intersectedOrdered = SortedRangeSet.intersectRanges(orderedSets);
        }
        return new FloatingPointValueSet(intersectedOrdered, includeNaN, true);
    }

    @Override
    public FloatingPointValueSet subtract(ValueSet other)
    {
        FloatingPointValueSet that = compatible(other);
        if (isNone() || that.isNone()) {
            return this;
        }
        if (this == that || that.isAll()) {
            return new FloatingPointValueSet(SortedRangeSet.none(getType()), false, true);
        }
        SortedRangeSet resultOrdered = that.allOrderedValues
                ? SortedRangeSet.none(getType())
                : orderedValues.subtractRanges(that.orderedValues);
        return withOrderedValues(resultOrdered, nanAllowed && !that.nanAllowed);
    }

    @Override
    public FloatingPointValueSet complement()
    {
        return new FloatingPointValueSet(orderedValues.complement(), !nanAllowed);
    }

    @Override
    public Optional<Collection<Object>> tryExpandRanges(int valuesLimit)
    {
        if (isNone()) {
            return Optional.of(List.of());
        }
        if (isDiscreteSet() && (long) orderedValues.getRangeCount() + (nanAllowed ? 1 : 0) <= valuesLimit) {
            return Optional.of(getDiscreteSet());
        }
        return Optional.empty();
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        // The lazily created legacy range view is deliberately not counted: the size must not change
        // after construction, because callers subtract a recomputed size from the one they added
        return INSTANCE_SIZE + orderedValues.getRetainedSizeInBytes();
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof FloatingPointValueSet that && nanAllowed == that.nanAllowed && orderedValues.equals(that.orderedValues);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(orderedValues, nanAllowed);
    }

    @Override
    public String toString()
    {
        return toString(10);
    }

    @Override
    public String toString(int limit)
    {
        return orderedValues.toString(limit) + (nanAllowed ? " OR NaN" : "");
    }

    public static SortedRangeSet allOrderedValues(Type type)
    {
        if (type.equals(DOUBLE)) {
            return ALL_ORDERED_DOUBLE_VALUES;
        }
        if (type.equals(REAL)) {
            return ALL_ORDERED_REAL_VALUES;
        }
        if (type.equals(NUMBER)) {
            return ALL_ORDERED_NUMBER_VALUES;
        }
        throw new IllegalArgumentException("Type does not support NaN: " + type);
    }

    /// Returns the ordered members of `values` as ranges. For a floating-point set, outer
    /// infinity bounds are unbounded, and a set of every ordered value has no ranges, so the
    /// caller must also account for [#requiresNaNPredicate]. Other value sets return their ranges.
    public static List<Range> orderedRanges(ValueSet values)
    {
        if (!(values instanceof FloatingPointValueSet floatingPoint)) {
            return values.getRanges().getOrderedRanges();
        }
        if (floatingPoint.allOrderedValues) {
            return List.of();
        }
        return floatingPoint.withOrderedValues(floatingPoint.orderedValues, false).getRanges().getOrderedRanges();
    }

    /// Returns the ranges of `values`, keeping inclusive infinity bounds on a floating-point set
    /// so that a consumer ordering NaN beyond the infinities excludes it.
    ///
    /// @throws IllegalArgumentException if `values` includes NaN
    public static Ranges boundedRanges(ValueSet values)
    {
        if (!(values instanceof FloatingPointValueSet floatingPoint)) {
            return values.getRanges();
        }
        if (floatingPoint.nanAllowed) {
            throw new IllegalArgumentException("NaN-containing set has no bounded ranges: " + values);
        }
        return floatingPoint.orderedValues.getRanges();
    }

    /// Whether `values` is a floating-point set, other than all values, whose enforcement
    /// requires a NaN predicate because it includes NaN or every ordered value.
    public static boolean requiresNaNPredicate(ValueSet values)
    {
        return values instanceof FloatingPointValueSet floatingPoint &&
                !floatingPoint.isAll() &&
                (floatingPoint.nanAllowed || floatingPoint.allOrderedValues);
    }

    public static Object nanValue(Type type)
    {
        if (type.equals(DOUBLE)) {
            return Double.NaN;
        }
        if (type.equals(REAL)) {
            return (long) floatToRawIntBits(Float.NaN);
        }
        if (type.equals(NUMBER)) {
            return TrinoNumber.from(new TrinoNumber.NotANumber());
        }
        throw new IllegalArgumentException("Type does not support NaN: " + type);
    }
}
