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
package io.trino.sql.planner.v2.cascades.property;

import com.google.common.collect.ImmutableList;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec.Grouped;

import java.util.List;
import java.util.function.IntUnaryOperator;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * The sort order of the rows within each task. When the rows are also on a single task, this is
 * the order of the whole relation.
 */
public sealed interface OrderingSpec
{
    /**
     * Rows are in no particular order.
     */
    record Unordered()
            implements OrderingSpec
    {
        @Override
        public List<SortKey> keys()
        {
            return ImmutableList.of();
        }
    }

    /**
     * Rows are sorted.
     *
     * @param keys the sort keys, from major to minor
     */
    record Sorted(List<SortKey> keys)
            implements OrderingSpec
    {
        public Sorted
        {
            keys = ImmutableList.copyOf(keys);
            checkArgument(!keys.isEmpty(), "keys is empty");
        }
    }

    record SortKey(int symbol, SortOrder order)
    {
        public SortKey
        {
            checkArgument(symbol >= 0, "symbol is negative");
            requireNonNull(order, "order is null");
        }
    }

    static Sorted from(OrderingScheme orderingScheme, SymbolTable symbols)
    {
        return new Sorted(orderingScheme.orderBy().stream()
                .map(symbol -> new SortKey(symbols.id(symbol), orderingScheme.ordering(symbol)))
                .collect(toImmutableList()));
    }

    /**
     * Returns the sort keys, from major to minor. There are none when the rows are unordered.
     */
    List<SortKey> keys();

    default OrderingSpec mapKeys(IntUnaryOperator mapping)
    {
        return switch (this) {
            case Unordered _ -> this;
            case Sorted(List<SortKey> keys) -> new Sorted(keys.stream()
                    .map(key -> new SortKey(mapping.applyAsInt(key.symbol()), key.order()))
                    .collect(toImmutableList()));
        };
    }

    /**
     * Returns whether rows in this order are also in the {@code required} order.
     * <p>
     * A key that is determined by the keys before it never breaks a tie, so it is ignored on
     * either side.
     */
    default boolean satisfies(OrderingSpec required, RowConstraints constraints)
    {
        if (required instanceof Unordered || equals(required)) {
            return true;
        }
        SymbolSet sorted = constraints.closure(SymbolSet.empty());
        int position = 0;
        for (SortKey key : required.keys()) {
            int symbol = constraints.canonical(key.symbol());
            if (sorted.contains(symbol)) {
                continue;
            }
            while (position < keys().size() && sorted.contains(constraints.canonical(keys().get(position).symbol()))) {
                position++;
            }
            if (position == keys().size()) {
                return false;
            }
            SortKey delivered = keys().get(position);
            if (constraints.canonical(delivered.symbol()) != symbol || delivered.order() != key.order()) {
                return false;
            }
            sorted = constraints.closure(sorted.union(SymbolSet.of(symbol)));
            position++;
        }
        return true;
    }

    /**
     * Returns whether rows in this order have equal values of the grouping symbols next to each other.
     */
    default boolean satisfies(LocalGroupingSpec required, RowConstraints constraints)
    {
        if (!(required instanceof Grouped(SymbolSet requiredSymbols))) {
            return true;
        }
        SymbolSet group = constraints.closure(requiredSymbols);
        SymbolSet needed = constraints.equivalences().canonical(requiredSymbols);
        SymbolSet prefix = SymbolSet.empty();
        if (constraints.closure(prefix).containsAll(needed)) {
            return true;
        }
        for (SortKey key : keys()) {
            int symbol = constraints.canonical(key.symbol());
            if (!group.contains(symbol)) {
                return false;
            }
            prefix = prefix.union(SymbolSet.of(symbol));
            if (constraints.closure(prefix).containsAll(needed)) {
                return true;
            }
        }
        return false;
    }
}
