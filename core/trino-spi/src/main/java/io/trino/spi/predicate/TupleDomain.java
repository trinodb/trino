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
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.errorprone.annotations.DoNotCall;
import io.trino.spi.type.Type;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;
import java.util.stream.Collector;

import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.lang.String.format;
import static java.util.Collections.unmodifiableList;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;
import static java.util.stream.Collectors.toMap;
import static java.util.stream.Collectors.toUnmodifiableList;

/**
 * Defines a set of valid tuples according to the constraints on each of its constituent columns
 */
public final class TupleDomain<T>
{
    private static final int INSTANCE_SIZE = instanceSize(TupleDomain.class);

    private static final TupleDomain<?> NONE = new TupleDomain<>(Optional.empty());
    private static final TupleDomain<?> ALL = new TupleDomain<>(Optional.of(Map.of()));

    /**
     * TupleDomain is internally represented as a normalized map of each column to its
     * respective allowable value Domain. Conceptually, these Domains can be thought of
     * as being AND'ed together to form the representative predicate.
     * <p>
     * This map is normalized in the following ways:
     * 1) The map will not contain Domain.none() as any of its values. If any of the Domain
     * values are Domain.none(), then the whole map will instead be null. This enforces the fact that
     * any single Domain.none() value effectively turns this TupleDomain into "none" as well.
     * 2) The map will not contain Domain.all() as any of its values. Our convention here is that
     * any unmentioned column is equivalent to having Domain.all(). To normalize this structure,
     * we remove any Domain.all() values from the map.
     */
    private final Optional<Map<T, Domain>> domains;

    private TupleDomain(Optional<Map<T, Domain>> domains)
    {
        this.domains = requireNonNull(domains, "domains is null");
    }

    public static <T> TupleDomain<T> withColumnDomains(Map<T, Domain> domains)
    {
        requireNonNull(domains, "domains is null");
        if (domains.isEmpty()) {
            return all();
        }
        Map<T, Domain> normalized = new LinkedHashMap<>();
        for (Entry<T, Domain> entry : domains.entrySet()) {
            Domain domain = entry.getValue();
            if (domain.isNone()) {
                return none();
            }
            if (!domain.isAll()) {
                normalized.put(entry.getKey(), domain);
            }
        }
        return withNormalizedColumnDomains(normalized);
    }

    // Takes ownership of a freshly created map containing neither ALL nor NONE domains.
    private static <T> TupleDomain<T> withNormalizedColumnDomains(Map<T, Domain> domains)
    {
        if (domains.isEmpty()) {
            return all();
        }
        return new TupleDomain<>(Optional.of(Collections.unmodifiableMap(domains)));
    }

    @SuppressWarnings("unchecked")
    public static <T> TupleDomain<T> none()
    {
        return (TupleDomain<T>) NONE;
    }

    @SuppressWarnings("unchecked")
    public static <T> TupleDomain<T> all()
    {
        return (TupleDomain<T>) ALL;
    }

    /**
     * Extract all column constraints that require exactly one value or only null in their respective Domains.
     * Returns an empty Optional if the Domain is none.
     */
    public static <T> Optional<Map<T, NullableValue>> extractFixedValues(TupleDomain<T> tupleDomain)
    {
        if (tupleDomain.getDomains().isEmpty()) {
            return Optional.empty();
        }

        return Optional.of(tupleDomain.getDomains().get()
                .entrySet().stream()
                .filter(entry -> entry.getValue().isNullableSingleValue())
                .collect(toLinkedMap(Entry::getKey, entry -> new NullableValue(entry.getValue().getType(), entry.getValue().getNullableSingleValue()))));
    }

    /**
     * Extract all column constraints that define a non-empty set of discrete values allowed for the columns in their respective Domains.
     * Returns an empty Optional if the Domain is none.
     */
    public static <T> Optional<Map<T, List<NullableValue>>> extractDiscreteValues(TupleDomain<T> tupleDomain)
    {
        if (tupleDomain.getDomains().isEmpty()) {
            return Optional.empty();
        }

        return Optional.of(tupleDomain.getDomains().get()
                .entrySet().stream()
                .filter(entry -> entry.getValue().isNullableDiscreteSet())
                .collect(toLinkedMap(
                        Entry::getKey,
                        entry -> {
                            Domain.DiscreteSet discreteValues = entry.getValue().getNullableDiscreteSet();
                            List<NullableValue> nullableValues = new ArrayList<>();
                            for (Object value : discreteValues.getNonNullValues()) {
                                nullableValues.add(new NullableValue(entry.getValue().getType(), value));
                            }
                            if (discreteValues.containsNull()) {
                                nullableValues.add(new NullableValue(entry.getValue().getType(), null));
                            }
                            return unmodifiableList(nullableValues);
                        })));
    }

    /**
     * Convert a map of columns to values into the TupleDomain which requires
     * those columns to be fixed to those values. Null is allowed as a fixed value.
     */
    public static <T> TupleDomain<T> fromFixedValues(Map<T, NullableValue> fixedValues)
    {
        return TupleDomain.withColumnDomains(fixedValues.entrySet().stream()
                .collect(toLinkedMap(
                        Entry::getKey,
                        entry -> {
                            Type type = entry.getValue().getType();
                            Object value = entry.getValue().getValue();
                            return value == null ? Domain.onlyNull(type) : Domain.singleValue(type, value);
                        })));
    }

    @JsonCreator
    @DoNotCall // For JSON deserialization only
    @Deprecated // Discourage usages in SPI consumers
    public static <T> TupleDomain<T> fromColumnDomains(@JsonProperty("columnDomains") Optional<List<ColumnDomain<T>>> columnDomains)
    {
        if (columnDomains.isEmpty()) {
            return none();
        }
        return withColumnDomains(columnDomains.get().stream()
                .collect(toLinkedMap(ColumnDomain::getColumn, ColumnDomain::getDomain)));
    }

    @JsonProperty
    @DoNotCall // For JSON serialization only
    @Deprecated // Discourage usages in SPI consumers
    public Optional<List<ColumnDomain<T>>> getColumnDomains()
    {
        return domains.map(map -> map.entrySet().stream()
                .map(entry -> new ColumnDomain<>(entry.getKey(), entry.getValue()))
                .collect(toUnmodifiableList()));
    }

    /**
     * Returns true if any tuples would satisfy this TupleDomain
     */
    public boolean isAll()
    {
        return domains.isPresent() && domains.get().isEmpty();
    }

    /**
     * Returns true if no tuple could ever satisfy this TupleDomain
     */
    public boolean isNone()
    {
        return domains.isEmpty();
    }

    /**
     * Gets the TupleDomain as a map of each column to its respective Domain.
     * - Will return an Optional.empty() if this is a 'none' TupleDomain.
     * - Unmentioned columns have an implicit value of Domain.all()
     * - The column Domains can be thought of as AND'ed to together to form the whole predicate
     */
    @JsonIgnore
    public Optional<Map<T, Domain>> getDomains()
    {
        return domains;
    }

    public Domain getDomain(T column, Type type)
    {
        if (domains.isEmpty()) {
            return Domain.none(type);
        }
        Domain domain = domains.get().get(column);
        if (domain != null && !domain.getType().equals(type)) {
            throw new IllegalArgumentException("Provided type %s does not match domain type %s for column %s".formatted(type, domain.getType(), column));
        }
        if (domain == null) {
            return Domain.all(type);
        }
        return domain;
    }

    /**
     * Returns the strict intersection of the TupleDomains.
     * The resulting TupleDomain represents the set of tuples that would be valid
     * in both TupleDomains.
     */
    public <U extends T> TupleDomain<T> intersect(TupleDomain<U> other)
    {
        requireNonNull(other, "other is null");
        if (isNone() || other.isAll() || equals(other)) {
            return this;
        }
        if (other.isNone() || isAll()) {
            return upcast(other);
        }

        Map<T, Domain> intersected = new LinkedHashMap<>(domains.orElseThrow());
        for (Entry<U, Domain> entry : other.domains.orElseThrow().entrySet()) {
            if (intersected.merge(entry.getKey(), entry.getValue(), Domain::intersect).isNone()) {
                return none();
            }
        }
        return withNormalizedColumnDomains(intersected);
    }

    public static <T> TupleDomain<T> intersect(List<? extends TupleDomain<? extends T>> domains)
    {
        if (domains.isEmpty()) {
            return all();
        }

        if (domains.size() == 1) {
            return upcast(domains.get(0));
        }

        if (domains.size() == 2) {
            return TupleDomain.<T>upcast(domains.get(0)).intersect(domains.get(1));
        }

        for (TupleDomain<? extends T> domain : domains) {
            if (domain.isNone()) {
                return none();
            }
        }

        TupleDomain<? extends T> first = domains.getFirst();
        boolean allEqual = true;
        int nonAllCount = 0;
        int firstNonAllIndex = -1;
        TupleDomain<? extends T> firstNonAll = null;
        TupleDomain<? extends T> secondNonAll = null;

        for (int i = 0; i < domains.size(); i++) {
            TupleDomain<? extends T> domain = domains.get(i);
            if (allEqual && i > 0 && !domain.equals(first)) {
                allEqual = false;
            }
            if (!domain.isAll()) {
                if (nonAllCount == 0) {
                    firstNonAll = domain;
                    firstNonAllIndex = i;
                }
                else if (nonAllCount == 1) {
                    secondNonAll = domain;
                }
                nonAllCount++;
            }
        }

        if (allEqual) {
            return upcast(first);
        }

        if (nonAllCount == 1) {
            return upcast(firstNonAll);
        }

        if (nonAllCount == 2) {
            return TupleDomain.<T>upcast(firstNonAll).intersect(secondNonAll);
        }

        Map<T, Domain> intersected = new LinkedHashMap<>(firstNonAll.getDomains().orElseThrow());
        Set<T> pairwiseMergedColumns = null;
        Map<T, List<Domain>> batchedByColumn = null;
        for (int i = firstNonAllIndex + 1; i < domains.size(); i++) {
            TupleDomain<? extends T> tupleDomain = domains.get(i);
            if (tupleDomain.isAll()) {
                continue;
            }
            for (Entry<? extends T, Domain> entry : tupleDomain.getDomains().orElseThrow().entrySet()) {
                T key = entry.getKey();
                Domain domain = entry.getValue();
                if (batchedByColumn != null) {
                    List<Domain> batched = batchedByColumn.get(key);
                    if (batched != null) {
                        batched.add(domain);
                        continue;
                    }
                }
                Domain existing = intersected.get(key);
                if (existing == null) {
                    intersected.put(key, domain);
                    continue;
                }
                boolean multiRangeOrEquatable = !existing.isSingleRangeOrAllOrNone() || !domain.isSingleRangeOrAllOrNone();
                if (multiRangeOrEquatable
                        && i < domains.size() - 1
                        && pairwiseMergedColumns != null
                        && pairwiseMergedColumns.contains(key)) {
                    if (batchedByColumn == null) {
                        batchedByColumn = new HashMap<>();
                    }
                    List<Domain> batched = new ArrayList<>();
                    batched.add(existing);
                    batched.add(domain);
                    batchedByColumn.put(key, batched);
                    continue;
                }
                // Intersect pairwise on the second occurrence to detect none early; batch from the third.
                Domain merged = existing.intersect(domain);
                if (merged.isNone()) {
                    return none();
                }
                intersected.put(key, merged);
                if (multiRangeOrEquatable && i < domains.size() - 1) {
                    if (pairwiseMergedColumns == null) {
                        pairwiseMergedColumns = new HashSet<>();
                    }
                    pairwiseMergedColumns.add(key);
                }
            }
        }

        if (batchedByColumn != null) {
            for (Entry<T, List<Domain>> entry : batchedByColumn.entrySet()) {
                Domain merged = Domain.intersect(entry.getValue());
                if (merged.isNone()) {
                    return none();
                }
                intersected.put(entry.getKey(), merged);
            }
        }

        return withNormalizedColumnDomains(intersected);
    }

    @SuppressWarnings("unchecked")
    private static <T> TupleDomain<T> upcast(TupleDomain<? extends T> domain)
    {
        // TupleDomain<T> is covariant with respect to T (because it's immutable), so it's a safe operation
        return (TupleDomain<T>) domain;
    }

    @SafeVarargs
    public static <T> TupleDomain<T> columnWiseUnion(TupleDomain<T> first, TupleDomain<T> second, TupleDomain<T>... rest)
    {
        List<TupleDomain<T>> domains = new ArrayList<>(rest.length + 2);
        domains.add(first);
        domains.add(second);
        domains.addAll(Arrays.asList(rest));

        return columnWiseUnion(domains);
    }

    /**
     * Returns the tuple domain that contains all other tuple domains, or {@code Optional.empty()} if they
     * are not supersets of each other.
     */
    public static <T> Optional<TupleDomain<T>> maximal(List<TupleDomain<T>> domains)
    {
        if (domains.isEmpty()) {
            return Optional.empty();
        }

        TupleDomain<T> largest = domains.get(0);
        for (int i = 1; i < domains.size(); i++) {
            TupleDomain<T> current = domains.get(i);

            if (current.contains(largest)) {
                largest = current;
            }
            else if (!largest.contains(current)) {
                return Optional.empty();
            }
        }

        return Optional.of(largest);
    }

    /// Returns a superset of the union by independently combining each column's domains.
    /// For `(a = 1, b = 2)` and `(a = 2, b = 3)`, the result also accepts `(a = 1, b = 3)`.
    /// Each individual column's union preserves exact membership, including null and NaN.
    public static <T> TupleDomain<T> columnWiseUnion(List<TupleDomain<T>> tupleDomains)
    {
        if (tupleDomains.isEmpty()) {
            throw new IllegalArgumentException("tupleDomains must have at least one element");
        }

        if (tupleDomains.size() == 1) {
            return tupleDomains.get(0);
        }

        // gather all common columns
        Set<T> commonColumns = new HashSet<>();

        // first, find a non-none domain
        boolean found = false;
        Iterator<TupleDomain<T>> domains = tupleDomains.iterator();
        while (domains.hasNext()) {
            TupleDomain<T> domain = domains.next();
            if (domain.isAll()) {
                return TupleDomain.all();
            }
            if (!domain.isNone()) {
                found = true;
                commonColumns.addAll(domain.getDomains().get().keySet());
                break;
            }
        }

        if (!found) {
            return TupleDomain.none();
        }

        // then, get the common columns
        while (domains.hasNext()) {
            TupleDomain<T> domain = domains.next();
            if (!domain.isNone()) {
                commonColumns.retainAll(domain.getDomains().get().keySet());
            }
        }

        // group domains by column (only for common columns)
        Map<T, List<Domain>> domainsByColumn = new LinkedHashMap<>(tupleDomains.size());

        for (TupleDomain<T> domain : tupleDomains) {
            if (!domain.isNone()) {
                for (Entry<T, Domain> entry : domain.getDomains().get().entrySet()) {
                    if (commonColumns.contains(entry.getKey())) {
                        List<Domain> domainForColumn = domainsByColumn.computeIfAbsent(entry.getKey(), _ -> new ArrayList<>());
                        domainForColumn.add(entry.getValue());
                    }
                }
            }
        }

        // finally, do the column-wise union
        Map<T, Domain> result = new LinkedHashMap<>(domainsByColumn.size());
        for (Entry<T, List<Domain>> entry : domainsByColumn.entrySet()) {
            Domain union = Domain.union(entry.getValue());
            if (!union.isAll()) {
                result.put(entry.getKey(), union);
            }
        }
        return withNormalizedColumnDomains(result);
    }

    /// Returns the union when it can be represented exactly, or an empty optional when
    /// independent column domains would admit additional tuples. A union is exact when
    /// one input contains all others or every input constrains the same single column.
    public static <T> Optional<TupleDomain<T>> strictUnion(List<TupleDomain<T>> domains)
    {
        if (domains.isEmpty()) {
            return Optional.of(none());
        }

        // Filter out NONE domains as they are no-ops for the purpose of OR
        List<TupleDomain<T>> nonNoneDomains = domains.stream()
                .filter(domain -> !domain.isNone())
                .collect(toList());

        if (nonNoneDomains.isEmpty()) {
            return Optional.of(none());
        }

        // If one TupleDomain is a superset of all others, it is the exact union
        Optional<TupleDomain<T>> maximal = maximal(nonNoneDomains);
        if (maximal.isPresent()) {
            return maximal;
        }

        // The column-wise union is equivalent to the strict union if all TupleDomains
        // consist of the same exact single column
        boolean allSingleMatchingColumn = nonNoneDomains.stream()
                .allMatch(domain -> domain.getDomains().isPresent() && domain.getDomains().get().size() == 1)
                && nonNoneDomains.stream()
                .map(domain -> domain.getDomains().get().keySet())
                .distinct()
                .count() == 1;

        if (!allSingleMatchingColumn) {
            // columnWiseUnion would be a superset of the strict union
            return Optional.empty();
        }

        TupleDomain<T> columnUnionedTupleDomain = columnWiseUnion(nonNoneDomains);

        return Optional.of(columnUnionedTupleDomain);
    }

    /**
     * Returns true only if there exists a strict intersection between the TupleDomains.
     * i.e. there exists some potential tuple that would be allowable in both TupleDomains.
     */
    public boolean overlaps(TupleDomain<T> other)
    {
        requireNonNull(other, "other is null");

        if (this.isNone() || other.isNone()) {
            return false;
        }
        if (this == other || this.isAll() || other.isAll()) {
            return true;
        }

        Map<T, Domain> thisDomains = this.domains.orElseThrow();
        Map<T, Domain> otherDomains = other.getDomains().orElseThrow();

        if (otherDomains.size() > thisDomains.size()) {
            Map<T, Domain> temporary = thisDomains;
            thisDomains = otherDomains;
            otherDomains = temporary;
        }
        for (Entry<T, Domain> entry : otherDomains.entrySet()) {
            Domain commonColumnDomain = thisDomains.get(entry.getKey());
            if (commonColumnDomain != null) {
                if (!commonColumnDomain.overlaps(entry.getValue())) {
                    return false;
                }
            }
        }
        // All the common columns have overlapping domains
        return true;
    }

    /**
     * Returns true only if the this TupleDomain contains all possible tuples that would be allowable by
     * the other TupleDomain.
     */
    public boolean contains(TupleDomain<T> other)
    {
        if (other.isNone() || this == other) {
            return true;
        }
        if (isNone()) {
            return false;
        }
        Map<T, Domain> thisDomains = domains.orElseThrow();
        Map<T, Domain> otherDomains = other.getDomains().orElseThrow();
        for (Entry<T, Domain> entry : thisDomains.entrySet()) {
            Domain otherDomain = otherDomains.get(entry.getKey());
            if (otherDomain == null || !entry.getValue().contains(otherDomain)) {
                return false;
            }
        }
        return true;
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
        TupleDomain<?> other = (TupleDomain<?>) obj;
        return Objects.equals(this.domains, other.domains);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(domains);
    }

    @Override
    public String toString()
    {
        if (isAll()) {
            return "ALL";
        }
        if (isNone()) {
            return "NONE";
        }
        return domains.orElseThrow().entrySet().stream()
                .collect(toLinkedMap(Entry::getKey, entry -> entry.getValue().toString()))
                .toString();
    }

    public TupleDomain<T> filter(BiPredicate<T, Domain> predicate)
    {
        requireNonNull(predicate, "predicate is null");
        if (isNone() || isAll()) {
            return this;
        }
        Map<T, Domain> original = domains.orElseThrow();
        Map<T, Domain> filtered = null;
        for (Entry<T, Domain> entry : original.entrySet()) {
            if (!predicate.test(entry.getKey(), entry.getValue())) {
                if (filtered == null) {
                    filtered = new LinkedHashMap<>(original);
                }
                filtered.remove(entry.getKey());
            }
        }
        return filtered == null ? this : withNormalizedColumnDomains(filtered);
    }

    public <U> TupleDomain<U> transformKeys(Function<T, U> function)
    {
        if (isNone()) {
            return none();
        }
        if (isAll()) {
            return all();
        }

        Map<T, Domain> domains = this.domains.orElseThrow();
        HashMap<U, Domain> result = new LinkedHashMap<>(domains.size());
        for (Entry<T, Domain> entry : domains.entrySet()) {
            U key = function.apply(entry.getKey());
            requireNonNull(key, () -> format("mapping function %s returned null for %s", function, entry.getKey()));

            Domain previous = result.put(key, entry.getValue());
            if (previous != null) {
                throw new IllegalArgumentException(format("Every argument must have a unique mapping. %s maps to %s and %s", entry.getKey(), entry.getValue(), previous));
            }
        }

        return withNormalizedColumnDomains(result);
    }

    public TupleDomain<T> simplify()
    {
        return transformDomains((_, domain) -> domain.simplify());
    }

    public TupleDomain<T> simplify(int threshold)
    {
        return transformDomains((_, domain) -> domain.simplify(threshold));
    }

    public TupleDomain<T> transformDomains(BiFunction<T, Domain, Domain> transformation)
    {
        requireNonNull(transformation, "transformation is null");
        if (isNone() || isAll()) {
            return this;
        }

        Map<T, Domain> original = domains.orElseThrow();
        Map<T, Domain> transformed = null;
        boolean none = false;
        for (Entry<T, Domain> entry : original.entrySet()) {
            Domain newDomain = requireNonNull(transformation.apply(entry.getKey(), entry.getValue()), "newDomain is null");
            none |= newDomain.isNone();
            // Invoke the transformation for every column, even after a NONE result.
            if (none || newDomain == entry.getValue()) {
                continue;
            }
            if (transformed == null) {
                transformed = new LinkedHashMap<>(original);
            }
            if (newDomain.isAll()) {
                transformed.remove(entry.getKey());
            }
            else {
                transformed.put(entry.getKey(), newDomain);
            }
        }
        if (none) {
            return none();
        }
        return transformed == null ? this : withNormalizedColumnDomains(transformed);
    }

    public Predicate<Map<T, NullableValue>> asPredicate()
    {
        if (isNone()) {
            return _ -> false;
        }
        Map<T, Domain> domains = this.domains.orElseThrow();
        return bindings -> {
            for (Entry<T, NullableValue> entry : bindings.entrySet()) {
                Domain domain = domains.get(entry.getKey());
                if (domain != null && !domain.includesNullableValue(entry.getValue().getValue())) {
                    return false;
                }
            }
            return true;
        };
    }

    // Available for Jackson serialization only!
    public static class ColumnDomain<C>
    {
        private final C column;
        private final Domain domain;

        @JsonCreator
        public ColumnDomain(
                @JsonProperty("column") C column,
                @JsonProperty("domain") Domain domain)
        {
            this.column = requireNonNull(column, "column is null");
            this.domain = requireNonNull(domain, "domain is null");
        }

        @JsonProperty
        public C getColumn()
        {
            return column;
        }

        @JsonProperty
        public Domain getDomain()
        {
            return domain;
        }
    }

    private static <T, K, U> Collector<T, ?, Map<K, U>> toLinkedMap(Function<? super T, ? extends K> keyMapper, Function<? super T, ? extends U> valueMapper)
    {
        return toMap(
                keyMapper,
                valueMapper,
                (u, v) -> { throw new IllegalStateException(format("Duplicate values for a key: %s and %s", u, v)); },
                LinkedHashMap::new);
    }

    public long getRetainedSizeInBytes(ToLongFunction<T> keySize)
    {
        return INSTANCE_SIZE
                + sizeOf(domains, value -> estimatedSizeOf(value, keySize, Domain::getRetainedSizeInBytes));
    }
}
