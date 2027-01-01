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
package io.trino.sql.planner.v2.cascades.cost;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Any;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Colocated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Exchanged;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Replicated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Source;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static java.util.Objects.requireNonNull;

/**
 * A partitioning of several inputs that puts their matching rows on the same task. Each input has a list
 * of keys, and rows match if the keys at the same position are equal.
 *
 * @param positions the positions of the keys that the rows are partitioned on
 * @param function the function that assigns the keys to a partition
 */
record CoPartitioning(IntImmutableList positions, PartitioningHandle function)
{
    CoPartitioning
    {
        requireNonNull(positions, "positions is null");
        requireNonNull(function, "function is null");
    }

    /**
     * Returns the partitionings for an operator that keeps the rows on their tasks, and has a required
     * distribution.
     *
     * @param keys the keys of each input
     * @param positions the positions of the keys that the output can be partitioned on
     */
    static List<CoPartitioning> partitionings(List<IntImmutableList> keys, IntImmutableList positions, DistributionSpec required, OperatorContext context)
    {
        if (positions.isEmpty()) {
            return ImmutableList.of();
        }
        if (required instanceof Hash(IntImmutableList requiredKeys, PartitioningHandle function)) {
            return positions.size() == requiredKeys.size() ? ImmutableList.of(new CoPartitioning(positions, function)) : ImmutableList.of();
        }
        if (isFromExchange(required)) {
            return exchangePartitionings(positions);
        }
        return ImmutableList.<CoPartitioning>builder()
                .addAll(exchangePartitionings(positions))
                .addAll(tablePartitionings(keys, positions, context))
                .build();
    }

    /**
     * Returns whether rows only have a distribution if an exchange sent them, which the buckets of a table never do.
     */
    private static boolean isFromExchange(DistributionSpec required)
    {
        return switch (required) {
            case Exchanged _ -> true;
            case Colocated(_, boolean exchanged) -> exchanged;
            case Any _, Single _, Distributed _, Source _, Hash _, Replicated _ -> false;
        };
    }

    /**
     * Returns the partitioning on all keys at the given positions, and on each one of them. A single key is
     * less precise, but an input or the consumer may already be partitioned that way.
     */
    private static List<CoPartitioning> exchangePartitionings(IntImmutableList positions)
    {
        ImmutableList.Builder<CoPartitioning> result = ImmutableList.builder();
        result.add(new CoPartitioning(positions, FIXED_HASH_DISTRIBUTION));
        if (positions.size() > 1) {
            positions.forEach(position -> result.add(new CoPartitioning(IntImmutableList.of(position), FIXED_HASH_DISTRIBUTION)));
        }
        return result.build();
    }

    /**
     * Returns the partitionings of tables that use a subset of the keys at the given positions. If only
     * one input reads such a table, the others can be sent to where the buckets of the table are.
     */
    private static List<CoPartitioning> tablePartitionings(List<IntImmutableList> keys, IntImmutableList positions, OperatorContext context)
    {
        if (context.tablePartitionings().isEmpty()) {
            return ImmutableList.of();
        }
        return context.tablePartitionings().stream()
                .flatMap(table -> IntStream.range(0, keys.size())
                        .mapToObj(input -> tablePartitioning(table, keys.get(input), context.input(input).constraints()))
                        .flatMap(Optional::stream)
                        .filter(partitioning -> positions.containsAll(partitioning.positions())))
                .distinct()
                .collect(toImmutableList());
    }

    /**
     * Returns the partitionings that every input has from a table of its own.
     */
    static List<CoPartitioning> sharedTablePartitionings(List<IntImmutableList> keys, OperatorContext context)
    {
        List<Set<CoPartitioning>> inputPartitionings = IntStream.range(0, keys.size())
                .mapToObj(input -> context.tablePartitionings().stream()
                        .map(table -> tablePartitioning(table, keys.get(input), context.input(input).constraints()))
                        .flatMap(Optional::stream)
                        .collect(toImmutableSet()))
                .collect(toImmutableList());
        return inputPartitionings.getFirst().stream()
                .filter(partitioning -> inputPartitionings.stream().allMatch(partitionings -> partitionings.contains(partitioning)))
                .collect(toImmutableList());
    }

    /**
     * Returns the partitioning of a table on the positions of its keys, if the input has all of them.
     */
    private static Optional<CoPartitioning> tablePartitioning(Hash table, IntImmutableList keys, RowConstraints constraints)
    {
        IntImmutableList positions = findPositions(table.keys(), keys, constraints);
        if (positions.size() < table.keys().size()) {
            return Optional.empty();
        }
        return Optional.of(new CoPartitioning(positions, table.function()));
    }

    boolean isOnAll(IntImmutableList allPositions)
    {
        return positions.containsAll(allPositions);
    }

    /**
     * Returns the distribution of the input with the given keys.
     */
    Hash distribution(IntImmutableList keys)
    {
        return new Hash(select(keys, positions), function);
    }

    static IntImmutableList allPositions(IntImmutableList keys)
    {
        int[] positions = new int[keys.size()];
        for (int i = 0; i < positions.length; i++) {
            positions[i] = i;
        }
        return new IntImmutableList(positions);
    }

    /**
     * Returns the position of a key for each symbol that is equal to one.
     */
    static IntImmutableList findPositions(IntImmutableList symbols, IntImmutableList keys, RowConstraints constraints)
    {
        int[] positions = new int[symbols.size()];
        int size = 0;
        for (int i = 0; i < symbols.size(); i++) {
            int position = indexOf(keys, symbols.getInt(i), constraints);
            if (position >= 0) {
                positions[size] = position;
                size++;
            }
        }
        return new IntImmutableList(positions, 0, size);
    }

    static IntImmutableList select(IntImmutableList values, IntImmutableList positions)
    {
        int[] selected = new int[positions.size()];
        for (int i = 0; i < selected.length; i++) {
            selected[i] = values.getInt(positions.getInt(i));
        }
        return new IntImmutableList(selected);
    }

    private static int indexOf(IntImmutableList symbols, int symbol, RowConstraints constraints)
    {
        for (int i = 0; i < symbols.size(); i++) {
            if (constraints.areEqual(symbols.getInt(i), symbol)) {
                return i;
            }
        }
        return -1;
    }
}
