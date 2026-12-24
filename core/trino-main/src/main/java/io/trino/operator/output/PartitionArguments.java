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
package io.trino.operator.output;

import com.google.common.collect.ImmutableList;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.type.Type;
import io.trino.sql.planner.Partitioning.ArgumentBinding;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.Symbol;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.Iterables.getOnlyElement;
import static java.util.Objects.requireNonNull;

/**
 * How a page partitioner reads a fragment's output partitioning. Each argument is an output
 * channel, or -1 with a constant. With replicated nulls, rows with a null in the single
 * partitioning column go to every partition.
 */
public record PartitionArguments(List<Integer> channels, List<Optional<NullableValue>> constants, List<Type> types, OptionalInt nullChannel)
{
    public PartitionArguments
    {
        channels = ImmutableList.copyOf(channels);
        constants = ImmutableList.copyOf(constants);
        types = ImmutableList.copyOf(types);
        requireNonNull(nullChannel, "nullChannel is null");
    }

    /**
     * Maps each partitioning argument to its channel in the output layout, which is fixed
     * because the fragment's root is an output sink.
     */
    public static PartitionArguments create(PartitioningScheme scheme)
    {
        List<Symbol> outputLayout = scheme.getOutputLayout();
        ImmutableList.Builder<Integer> channels = ImmutableList.builder();
        ImmutableList.Builder<Optional<NullableValue>> constants = ImmutableList.builder();
        ImmutableList.Builder<Type> types = ImmutableList.builder();
        for (ArgumentBinding argument : scheme.getPartitioning().getArguments()) {
            if (argument.isConstant()) {
                channels.add(-1);
                constants.add(Optional.of(argument.getConstant()));
                types.add(argument.getConstant().getType());
            }
            else {
                channels.add(outputLayout.indexOf(argument.getColumn()));
                constants.add(Optional.empty());
                types.add(argument.getColumn().type());
            }
        }

        OptionalInt nullChannel = OptionalInt.empty();
        Set<Symbol> partitioningColumns = scheme.getPartitioning().getColumns();

        // partitioningColumns expected to have one column in the normal case, and zero columns when partitioning on a constant
        checkArgument(!scheme.isReplicateNullsAndAny() || partitioningColumns.size() <= 1);
        if (scheme.isReplicateNullsAndAny() && partitioningColumns.size() == 1) {
            nullChannel = OptionalInt.of(outputLayout.indexOf(getOnlyElement(partitioningColumns)));
        }
        return new PartitionArguments(channels.build(), constants.build(), types.build(), nullChannel);
    }
}
