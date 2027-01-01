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
package io.trino.sql.planner.v2.finalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.predicate.NullableValue;
import io.trino.sql.planner.Symbol;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.planner.v2.finalization.Streams.Kind.FIXED;
import static io.trino.sql.planner.v2.finalization.Streams.Kind.MULTIPLE;
import static io.trino.sql.planner.v2.finalization.Streams.Kind.SINGLE;
import static java.util.Objects.requireNonNull;

/**
 * How the rows of a task are spread over its drivers.
 *
 * @param partitionedOn the columns that decide which stream a row is in, or empty if that is not known. A single
 *         stream is partitioned on no columns.
 * @param ordered whether the order of the rows matters to the query. This takes a single stream.
 * @param singleNode whether only one task has rows
 * @param constants the columns that have the same value in all rows
 */
record Streams(
        Kind kind,
        Optional<List<Symbol>> partitionedOn,
        boolean ordered,
        boolean singleNode,
        OrganizedRows organization,
        Map<Symbol, NullableValue> constants)
{
    enum Kind
    {
        SINGLE,
        /**
         * The number of streams depends on the splits.
         */
        MULTIPLE,
        /**
         * There is one stream for each driver.
         */
        FIXED,
    }

    private static final Optional<List<Symbol>> ON_NO_COLUMNS = Optional.of(ImmutableList.of());

    Streams
    {
        requireNonNull(kind, "kind is null");
        requireNonNull(partitionedOn, "partitionedOn is null");
        partitionedOn = partitionedOn.map(ImmutableList::copyOf);
        checkArgument(kind != SINGLE || partitionedOn.equals(ON_NO_COLUMNS), "a single stream must be partitioned on no columns");
        checkArgument(!ordered || kind == SINGLE, "ordered rows must be in a single stream");
        constants = ImmutableMap.copyOf(constants);
        organization = organization.withConstants(constants.keySet());
    }

    private Streams(Kind kind, Optional<List<Symbol>> partitionedOn, boolean ordered)
    {
        this(kind, partitionedOn, ordered, false, OrganizedRows.none(), ImmutableMap.of());
    }

    static Streams single()
    {
        return new Streams(SINGLE, ON_NO_COLUMNS, false);
    }

    static Streams singleOrdered()
    {
        return new Streams(SINGLE, ON_NO_COLUMNS, true);
    }

    static Streams multiple(Optional<List<Symbol>> partitionedOn)
    {
        return new Streams(MULTIPLE, partitionedOn, false);
    }

    static Streams fixed(Optional<List<Symbol>> partitionedOn)
    {
        return new Streams(FIXED, partitionedOn, false);
    }

    boolean isSingle()
    {
        return kind == SINGLE;
    }

    boolean isPartitionedOn(Collection<Symbol> columns)
    {
        // Rows that agree on more columns also agree on these
        return partitionedOn.isPresent() && ImmutableSet.copyOf(columns).containsAll(partitionedOn.get());
    }

    Streams withOrdered(boolean ordered)
    {
        if (ordered == this.ordered) {
            return this;
        }
        return new Streams(kind, partitionedOn, ordered, singleNode, organization, constants);
    }

    Streams withSingleNode(boolean singleNode)
    {
        if (singleNode == this.singleNode) {
            return this;
        }
        return new Streams(kind, partitionedOn, ordered, singleNode, organization, constants);
    }

    Streams withPartitionedOn(Optional<List<Symbol>> partitionedOn)
    {
        return new Streams(kind, partitionedOn, ordered, singleNode, organization, constants);
    }

    /**
     * Replaces what is known about the order of the rows. The constants are always part of it.
     */
    Streams withOrganization(OrganizedRows organization)
    {
        return new Streams(kind, partitionedOn, ordered, singleNode, organization, constants);
    }

    Streams withConstants(Map<Symbol, NullableValue> constants)
    {
        return new Streams(kind, partitionedOn, ordered, singleNode, organization, constants);
    }

    /**
     * Returns the same streams with other columns in them.
     */
    Streams withoutColumns()
    {
        return new Streams(kind, isSingle() ? partitionedOn : Optional.empty(), ordered, singleNode, OrganizedRows.none(), ImmutableMap.of());
    }

    /**
     * @param translator returns the new name of a column, or empty if the column is no longer there
     */
    Streams translate(Function<Symbol, Optional<Symbol>> translator)
    {
        return new Streams(
                kind,
                partitionedOn.flatMap(columns -> translate(columns, translator)),
                ordered,
                singleNode,
                organization.translate(translator),
                translate(constants, translator));
    }

    private static Optional<List<Symbol>> translate(List<Symbol> columns, Function<Symbol, Optional<Symbol>> translator)
    {
        ImmutableList.Builder<Symbol> result = ImmutableList.builderWithExpectedSize(columns.size());
        for (Symbol column : columns) {
            Optional<Symbol> translated = translator.apply(column);
            if (translated.isEmpty()) {
                return Optional.empty();
            }
            result.add(translated.get());
        }
        return Optional.of(result.build());
    }

    private static Map<Symbol, NullableValue> translate(Map<Symbol, NullableValue> constants, Function<Symbol, Optional<Symbol>> translator)
    {
        if (constants.isEmpty()) {
            return constants;
        }
        ImmutableMap.Builder<Symbol, NullableValue> result = ImmutableMap.builderWithExpectedSize(constants.size());
        constants.forEach((column, value) -> translator.apply(column).ifPresent(translated -> result.put(translated, value)));
        return result.buildKeepingLast();
    }
}
