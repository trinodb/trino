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
import io.trino.spi.type.Type;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collector;
import java.util.stream.Stream;

import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.DEFAULT_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.predicate.Utils.TUPLE_DOMAIN_TYPE_OPERATORS;
import static io.trino.spi.predicate.Utils.handleThrowable;
import static io.trino.spi.type.TypeUtils.blockToNativeValue;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static java.lang.String.format;
import static java.util.Collections.unmodifiableSet;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toCollection;
import static java.util.stream.Collectors.toUnmodifiableList;

/**
 * A set containing values that are uniquely identifiable.
 * Assumes an infinite number of possible values. The values may be collectively included
 * or collectively excluded.
 */
public class EquatableValueSet
        implements ValueSet
{
    private static final int INSTANCE_SIZE = instanceSize(EquatableValueSet.class);

    private final Type type;
    private final boolean inclusive;
    private final Set<ValueEntry> entries;

    @JsonCreator
    public EquatableValueSet(
            @JsonProperty("type") Type type,
            @JsonProperty("inclusive") boolean inclusive,
            @JsonProperty("entries") Set<ValueEntry> entries)
    {
        this(type, inclusive, entries, true);
    }

    private EquatableValueSet(Type type, boolean inclusive, Set<ValueEntry> entries, boolean copyEntries)
    {
        requireNonNull(type, "type is null");
        requireNonNull(entries, "entries is null");

        if (!type.isComparable()) {
            throw new IllegalArgumentException("Type is not comparable: " + type);
        }
        if (type.isOrderable()) {
            throw new IllegalArgumentException("Use SortedRangeSet instead");
        }
        this.type = type;
        this.inclusive = inclusive;
        this.entries = unmodifiableSet(copyEntries ? new LinkedHashSet<>(entries) : entries);
    }

    static EquatableValueSet none(Type type)
    {
        return new EquatableValueSet(type, true, Set.of(), false);
    }

    static EquatableValueSet all(Type type)
    {
        return new EquatableValueSet(type, false, Set.of(), false);
    }

    static EquatableValueSet of(Type type, Object first, Object... rest)
    {
        Set<ValueEntry> set = new LinkedHashSet<>();
        set.add(ValueEntry.create(type, first));
        for (Object value : rest) {
            set.add(ValueEntry.create(type, value));
        }
        return new EquatableValueSet(type, true, set, false);
    }

    static EquatableValueSet copyOf(Type type, Collection<?> values)
    {
        return new EquatableValueSet(type, true, values.stream()
                .map(value -> ValueEntry.create(type, value))
                .collect(toLinkedSet()), false);
    }

    static EquatableValueSet copyOf(Type type, Block values)
    {
        Set<ValueEntry> entries = new LinkedHashSet<>();
        for (int position = 0; position < values.getPositionCount(); position++) {
            entries.add(new ValueEntry(type, values.getSingleValueBlock(position)));
        }
        return new EquatableValueSet(type, true, entries, false);
    }

    @JsonProperty
    @Override
    public Type getType()
    {
        return type;
    }

    @JsonProperty
    public boolean inclusive()
    {
        return inclusive;
    }

    @JsonProperty
    public Set<ValueEntry> getEntries()
    {
        return entries;
    }

    public Collection<Object> getValues()
    {
        return entries.stream()
                .map(ValueEntry::getValue)
                .collect(toUnmodifiableList());
    }

    public int getValuesCount()
    {
        return entries.size();
    }

    @Override
    public boolean isNone()
    {
        return inclusive && entries.isEmpty();
    }

    @Override
    public boolean isAll()
    {
        return !inclusive && entries.isEmpty();
    }

    @Override
    public boolean isSingleValue()
    {
        return inclusive && entries.size() == 1;
    }

    @Override
    public Object getSingleValue()
    {
        if (!isSingleValue()) {
            throw new IllegalStateException("EquatableValueSet does not have just a single value");
        }
        return entries.iterator().next().getValue();
    }

    @Override
    public boolean isDiscreteSet()
    {
        return inclusive && !entries.isEmpty();
    }

    @Override
    public List<Object> getDiscreteSet()
    {
        if (!isDiscreteSet()) {
            throw new IllegalStateException("EquatableValueSet is not a discrete set");
        }
        return entries.stream()
                .map(ValueEntry::getValue)
                .collect(toUnmodifiableList());
    }

    @Override
    public boolean containsValue(Object value)
    {
        return inclusive == entries.contains(ValueEntry.create(type, value));
    }

    @Override
    public DiscreteValues getDiscreteValues()
    {
        return new DiscreteValues()
        {
            @Override
            public boolean isInclusive()
            {
                return EquatableValueSet.this.inclusive();
            }

            @Override
            public Collection<Object> getValues()
            {
                return EquatableValueSet.this.getValues();
            }

            @Override
            public int getValuesCount()
            {
                return EquatableValueSet.this.getValuesCount();
            }
        };
    }

    @Override
    public ValuesProcessor getValuesProcessor()
    {
        return new ValuesProcessor()
        {
            @Override
            public <T> T transform(Function<Ranges, T> rangesFunction, Function<DiscreteValues, T> valuesFunction, Function<AllOrNone, T> allOrNoneFunction)
            {
                return valuesFunction.apply(getDiscreteValues());
            }

            @Override
            public void consume(Consumer<Ranges> rangesConsumer, Consumer<DiscreteValues> valuesConsumer, Consumer<AllOrNone> allOrNoneConsumer)
            {
                valuesConsumer.accept(getDiscreteValues());
            }
        };
    }

    @Override
    public EquatableValueSet intersect(ValueSet other)
    {
        EquatableValueSet otherValueSet = checkCompatibility(other);
        if (this == otherValueSet || isNone() || otherValueSet.isAll()) {
            return this;
        }
        if (isAll() || otherValueSet.isNone()) {
            return otherValueSet;
        }

        if (inclusive && otherValueSet.inclusive()) {
            return new EquatableValueSet(type, true, intersect(entries, otherValueSet.entries), false);
        }
        if (inclusive) {
            return new EquatableValueSet(type, true, subtract(entries, otherValueSet.entries), false);
        }
        if (otherValueSet.inclusive()) {
            return new EquatableValueSet(type, true, subtract(otherValueSet.entries, entries), false);
        }
        return new EquatableValueSet(type, false, union(otherValueSet.entries, entries), false);
    }

    static EquatableValueSet intersectAll(List<EquatableValueSet> sets)
    {
        EquatableValueSet first = sets.getFirst();
        Type type = first.type;
        List<EquatableValueSet> inputs = new ArrayList<>(sets.size());
        for (EquatableValueSet input : sets) {
            first.checkCompatibility(input);
            if (input.isNone()) {
                return input;
            }
            if (!input.isAll()) {
                inputs.add(input);
            }
        }
        if (inputs.isEmpty()) {
            return all(type);
        }
        if (inputs.size() == 1) {
            return inputs.getFirst();
        }

        EquatableValueSet smallestIncluded = null;
        for (EquatableValueSet input : inputs) {
            if (input.inclusive && (smallestIncluded == null || input.entries.size() < smallestIncluded.entries.size())) {
                smallestIncluded = input;
            }
        }

        if (smallestIncluded != null) {
            Set<ValueEntry> result = new LinkedHashSet<>(smallestIncluded.entries);
            for (EquatableValueSet input : inputs) {
                if (input == smallestIncluded) {
                    continue;
                }
                if (input.inclusive) {
                    result.retainAll(input.entries);
                }
                else {
                    result.removeAll(input.entries);
                }
                if (result.isEmpty()) {
                    return none(type);
                }
            }
            if (result.size() == smallestIncluded.entries.size()) {
                return smallestIncluded;
            }
            // Drop excess hash table capacity when less than half of the entries survive
            if (result.size() < smallestIncluded.entries.size() / 2) {
                result = new LinkedHashSet<>(result);
            }
            return new EquatableValueSet(type, true, result, false);
        }

        EquatableValueSet firstExcluded = inputs.getFirst();
        Set<ValueEntry> result = new LinkedHashSet<>(firstExcluded.entries);
        for (int index = 1; index < inputs.size(); index++) {
            result.addAll(inputs.get(index).entries);
        }
        if (result.size() == firstExcluded.entries.size()) {
            return firstExcluded;
        }
        return new EquatableValueSet(type, false, result, false);
    }

    @Override
    public boolean overlaps(ValueSet other)
    {
        EquatableValueSet otherValueSet = checkCompatibility(other);

        if (inclusive && otherValueSet.inclusive()) {
            return setsOverlap(entries, otherValueSet.entries);
        }
        if (inclusive) {
            return !otherValueSet.entries.containsAll(entries);
        }
        if (otherValueSet.inclusive()) {
            return !entries.containsAll(otherValueSet.entries);
        }
        return true;
    }

    @Override
    public EquatableValueSet union(ValueSet other)
    {
        EquatableValueSet otherValueSet = checkCompatibility(other);
        if (this == otherValueSet || isAll() || otherValueSet.isNone()) {
            return this;
        }
        if (isNone() || otherValueSet.isAll()) {
            return otherValueSet;
        }

        if (inclusive && otherValueSet.inclusive()) {
            return new EquatableValueSet(type, true, union(entries, otherValueSet.entries), false);
        }
        if (inclusive) {
            return new EquatableValueSet(type, false, subtract(otherValueSet.entries, entries), false);
        }
        if (otherValueSet.inclusive()) {
            return new EquatableValueSet(type, false, subtract(entries, otherValueSet.entries), false);
        }
        return new EquatableValueSet(type, false, intersect(otherValueSet.entries, entries), false);
    }

    @Override
    public ValueSet union(Collection<ValueSet> others)
    {
        // Validate every input before returning early. Empty sets and repeated references to this do not change the union.
        List<EquatableValueSet> inputs = new ArrayList<>(others.size() + 1);
        if (!isNone()) {
            inputs.add(this);
        }
        EquatableValueSet all = isAll() ? this : null;
        for (ValueSet other : others) {
            EquatableValueSet input = checkCompatibility(other);
            if (input == this || input.isNone()) {
                continue;
            }
            if (all == null && input.isAll()) {
                all = input;
            }
            inputs.add(input);
        }
        if (all != null) {
            return all;
        }
        if (inputs.isEmpty()) {
            return this;
        }
        if (inputs.size() == 1) {
            return inputs.getFirst();
        }

        EquatableValueSet smallestExcluded = null;
        for (EquatableValueSet input : inputs) {
            if (!input.inclusive && (smallestExcluded == null || input.entries.size() < smallestExcluded.entries.size())) {
                smallestExcluded = input;
            }
        }

        // A union containing exclusions excludes the intersection of those entries,
        // minus every explicitly included value. Copy only the smallest exclusion set, then narrow it by the other inputs.
        if (smallestExcluded != null) {
            Set<ValueEntry> result = new LinkedHashSet<>(smallestExcluded.entries);
            for (EquatableValueSet input : inputs) {
                if (input == smallestExcluded) {
                    continue;
                }
                if (input.inclusive) {
                    result.removeAll(input.entries);
                }
                else {
                    result.retainAll(input.entries);
                }
                if (result.isEmpty()) {
                    break;
                }
            }
            if (result.size() == smallestExcluded.entries.size()) {
                return smallestExcluded;
            }
            if (result.isEmpty()) {
                return all(type);
            }
            // Removing entries does not shrink the backing hash table.
            if (result.size() < smallestExcluded.entries.size() / 2) {
                result = new LinkedHashSet<>(result);
            }
            return new EquatableValueSet(type, false, result, false);
        }

        EquatableValueSet first = inputs.getFirst();
        Set<ValueEntry> result = new LinkedHashSet<>(first.entries);
        for (int index = 1; index < inputs.size(); index++) {
            result.addAll(inputs.get(index).entries);
        }
        if (result.size() == first.entries.size()) {
            return first;
        }
        return new EquatableValueSet(type, true, result, false);
    }

    @Override
    public boolean contains(ValueSet other)
    {
        EquatableValueSet otherValueSet = checkCompatibility(other);

        if (inclusive && otherValueSet.inclusive()) {
            return entries.containsAll(otherValueSet.entries);
        }
        if (inclusive) {
            /* Note: This isn't correct for a finite universe of values.
             * For example, for boolean universe: {true, false}
             * `this` being [inclusive, {true}] and `other` being [excluding, {false}]
             * `this.contains(other)` should return true, since the domains are equal.
             * However, we return false for consistency with `this.union(other).equals(this)`
             */
            return false;
        }
        if (otherValueSet.inclusive()) {
            return !setsOverlap(entries, otherValueSet.entries);
        }
        return otherValueSet.entries.containsAll(entries);
    }

    @Override
    public EquatableValueSet complement()
    {
        return new EquatableValueSet(type, !inclusive, entries, false);
    }

    @Override
    public String toString()
    {
        return toString(10);
    }

    @Override
    public String toString(int limit)
    {
        return new StringJoiner(", ", EquatableValueSet.class.getSimpleName() + "[", "]")
                .add("type=" + type)
                .add("values=" + getValuesCount())
                .add(formatValues(limit))
                .toString();
    }

    @Override
    public Optional<Collection<Object>> tryExpandRanges(int valuesLimit)
    {
        if (inclusive() && getValuesCount() <= valuesLimit) {
            return Optional.of(getValues());
        }
        return Optional.empty();
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        // type is not accounted for as the instances are cached (by TypeRegistry) and shared
        return INSTANCE_SIZE + estimatedSizeOf(entries, ValueEntry::getRetainedSizeInBytes);
    }

    private String formatValues(int limit)
    {
        return Stream.concat(
                        entries.stream()
                                .map(entry -> type.getObjectValue(entry.getBlock(), 0).toString())
                                .limit(limit),
                        limit < getValuesCount() ? Stream.of("...") : Stream.of())
                .collect(joining(", ", inclusive ? "{" : "EXCLUDES{", "}"));
    }

    private static <T> Set<T> intersect(Set<T> set1, Set<T> set2)
    {
        if (set1.size() > set2.size()) {
            return intersect(set2, set1);
        }
        return set1.stream()
                .filter(set2::contains)
                .collect(toLinkedSet());
    }

    private static <T> boolean setsOverlap(Set<T> set1, Set<T> set2)
    {
        if (set1.size() > set2.size()) {
            return setsOverlap(set2, set1);
        }
        for (T element : set1) {
            if (set2.contains(element)) {
                return true;
            }
        }
        return false;
    }

    private static <T> Set<T> union(Set<T> set1, Set<T> set2)
    {
        return Stream.concat(set1.stream(), set2.stream())
                .collect(toLinkedSet());
    }

    private static <T> Set<T> subtract(Set<T> set1, Set<T> set2)
    {
        return set1.stream()
                .filter(value -> !set2.contains(value))
                .collect(toLinkedSet());
    }

    private EquatableValueSet checkCompatibility(ValueSet other)
    {
        if (!getType().equals(other.getType())) {
            throw new IllegalStateException(format("Mismatched types: %s vs %s", getType(), other.getType()));
        }
        if (!(other instanceof EquatableValueSet equatableValueSet)) {
            throw new IllegalStateException(format("ValueSet is not a EquatableValueSet: %s", other.getClass()));
        }
        return equatableValueSet;
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(type, inclusive, entries);
    }

    @Override
    public boolean equals(Object obj)
    {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        EquatableValueSet other = (EquatableValueSet) obj;
        return Objects.equals(this.type, other.type)
                && this.inclusive == other.inclusive
                && Objects.equals(this.entries, other.entries);
    }

    public static class ValueEntry
    {
        private static final int INSTANCE_SIZE = instanceSize(ValueEntry.class);

        private final Type type;
        private final Block block;
        private final MethodHandle equalOperator;
        private final MethodHandle hashCodeOperator;

        @JsonCreator
        public ValueEntry(
                @JsonProperty("type") Type type,
                @JsonProperty("block") Block block)
        {
            this.type = requireNonNull(type, "type is null");
            this.block = requireNonNull(block, "block is null");

            if (block.getPositionCount() != 1) {
                throw new IllegalArgumentException("Block should only have one position");
            }
            this.equalOperator = TUPLE_DOMAIN_TYPE_OPERATORS.getEqualOperator(type, simpleConvention(DEFAULT_ON_NULL, BLOCK_POSITION, BLOCK_POSITION));
            this.hashCodeOperator = TUPLE_DOMAIN_TYPE_OPERATORS.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION));
        }

        public static ValueEntry create(Type type, Object value)
        {
            requireNonNull(value, "value is null");
            return new ValueEntry(type, writeNativeValue(type, value));
        }

        @JsonProperty
        public Type getType()
        {
            return type;
        }

        @JsonProperty
        public Block getBlock()
        {
            return block;
        }

        public Object getValue()
        {
            return blockToNativeValue(type, block);
        }

        @Override
        public int hashCode()
        {
            try {
                return (int) (long) hashCodeOperator.invokeExact(block, 0);
            }
            catch (Throwable throwable) {
                throw handleThrowable(throwable);
            }
        }

        @Override
        public boolean equals(Object obj)
        {
            if (this == obj) {
                return true;
            }
            if (obj == null || getClass() != obj.getClass()) {
                return false;
            }
            ValueEntry other = (ValueEntry) obj;
            if (!Objects.equals(this.type, other.type)) {
                return false;
            }

            boolean result;
            try {
                result = (boolean) equalOperator.invokeExact(this.block, 0, other.block, 0);
            }
            catch (Throwable throwable) {
                throw handleThrowable(throwable);
            }
            return result;
        }

        public long getRetainedSizeInBytes()
        {
            // type is not accounted for as the instances are cached (by TypeRegistry) and shared
            return INSTANCE_SIZE + block.getRetainedSizeInBytes();
        }
    }

    private static <T> Collector<T, ?, Set<T>> toLinkedSet()
    {
        return toCollection(LinkedHashSet::new);
    }
}
