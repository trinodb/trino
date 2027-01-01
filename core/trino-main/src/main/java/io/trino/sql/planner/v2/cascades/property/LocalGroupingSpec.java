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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Whether rows with equal values of some symbols arrive next to each other within each task. An
 * aggregation can then process its input one group at a time, without a hash table.
 * <p>
 * An {@link OrderingSpec} on the same symbols implies this property.
 */
public sealed interface LocalGroupingSpec
{
    /**
     * Nothing is known about the grouping of the rows.
     */
    record Ungrouped()
            implements LocalGroupingSpec {}

    /**
     * Rows that agree on all symbols are next to each other.
     */
    record Grouped(SymbolSet symbols)
            implements LocalGroupingSpec
    {
        public Grouped
        {
            requireNonNull(symbols, "symbols is null");
            checkArgument(!symbols.isEmpty(), "symbols is empty");
        }
    }

    /**
     * Being grouped on more symbols, or on fewer, does not help: rows grouped on {@code (a, b)} can
     * return to an earlier value of {@code a}. The two sets must determine each other.
     */
    default boolean satisfies(LocalGroupingSpec required, RowConstraints constraints)
    {
        return switch (required) {
            case Ungrouped _ -> true;
            case Grouped(SymbolSet requiredSymbols) -> this instanceof Grouped(SymbolSet symbols) &&
                    constraints.closure(symbols).equals(constraints.closure(requiredSymbols));
        };
    }
}
