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
import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.v2.finalization.Streams.Kind;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.v2.finalization.Streams.Kind.FIXED;
import static io.trino.sql.planner.v2.finalization.Streams.Kind.MULTIPLE;
import static io.trino.sql.planner.v2.finalization.Streams.Kind.SINGLE;
import static java.util.Objects.requireNonNull;

/**
 * The streams that an operator needs or prefers for its input.
 *
 * @param kind the kind of the streams, or empty if any will do
 * @param partitionedOn the columns that must decide which stream a row is in, or empty if any will do
 * @param exactColumns whether the streams must be partitioned on exactly these columns in this order
 * @param orderSensitive whether a single stream of ordered rows is good enough, because more streams would lose the order
 */
record StreamRequirement(Optional<Kind> kind, Optional<List<Symbol>> partitionedOn, boolean exactColumns, boolean orderSensitive)
{
    private static final StreamRequirement ANY = new StreamRequirement(Optional.empty(), Optional.empty(), false, false);
    private static final StreamRequirement ANY_ORDER_SENSITIVE = new StreamRequirement(Optional.empty(), Optional.empty(), false, true);
    private static final StreamRequirement SINGLE_STREAM = new StreamRequirement(Optional.of(SINGLE), Optional.empty(), false, false);
    private static final StreamRequirement PARALLEL_STREAMS = new StreamRequirement(Optional.of(MULTIPLE), Optional.empty(), false, false);
    private static final StreamRequirement FIXED_STREAMS = new StreamRequirement(Optional.of(FIXED), Optional.empty(), false, false);

    StreamRequirement
    {
        requireNonNull(kind, "kind is null");
        requireNonNull(partitionedOn, "partitionedOn is null");
        partitionedOn = partitionedOn.map(ImmutableList::copyOf);
        checkArgument(!orderSensitive || partitionedOn.isEmpty(), "partitioned streams lose the order of the rows");
    }

    static StreamRequirement any()
    {
        return ANY;
    }

    static StreamRequirement singleStream()
    {
        return SINGLE_STREAM;
    }

    static StreamRequirement parallelStreams()
    {
        return PARALLEL_STREAMS;
    }

    static StreamRequirement fixedStreams()
    {
        return FIXED_STREAMS;
    }

    /**
     * Rows that agree on the given columns are in the same stream.
     */
    static StreamRequirement streamsPartitionedOn(Collection<Symbol> columns)
    {
        if (columns.isEmpty()) {
            return SINGLE_STREAM;
        }
        return new StreamRequirement(Optional.of(FIXED), Optional.of(ImmutableSet.copyOf(columns).asList()), false, false);
    }

    /**
     * The hash of exactly the given columns decides which stream a row is in.
     */
    static StreamRequirement streamsHashedBy(List<Symbol> columns)
    {
        if (columns.isEmpty()) {
            return SINGLE_STREAM;
        }
        return new StreamRequirement(Optional.of(FIXED), Optional.of(columns), true, false);
    }

    boolean wantsSingleStream()
    {
        return kind.isPresent() && kind.get() == SINGLE;
    }

    boolean wantsParallelStreams()
    {
        return kind.isPresent() && kind.get() != SINGLE;
    }

    /**
     * Returns the requirement of an operator that does not care about its streams, but keeps the order of the rows.
     */
    StreamRequirement onlyOrder()
    {
        return orderSensitive ? ANY_ORDER_SENSITIVE : ANY;
    }

    StreamRequirement withOrderSensitivity()
    {
        return new StreamRequirement(kind, Optional.empty(), false, true);
    }

    StreamRequirement withParallelStreams()
    {
        if (wantsParallelStreams()) {
            return this;
        }
        return new StreamRequirement(Optional.of(MULTIPLE), Optional.empty(), false, orderSensitive);
    }

    /**
     * Adds that the rows that agree on the given columns must be in the same stream. If possible, one exchange meets
     * this requirement and the new one.
     */
    StreamRequirement withPartitioning(List<Symbol> columns)
    {
        if (columns.isEmpty()) {
            return SINGLE_STREAM;
        }
        List<Symbol> partitioning = columns;
        if (partitionedOn.isPresent()) {
            if (exactColumns) {
                if (partitionedOn.get().equals(columns)) {
                    return this;
                }
            }
            else {
                List<Symbol> common = columns.stream()
                        .distinct()
                        .filter(partitionedOn.get()::contains)
                        .collect(toImmutableList());
                if (!common.isEmpty()) {
                    partitioning = common;
                }
            }
        }
        return new StreamRequirement(kind, Optional.of(partitioning), false, false);
    }

    /**
     * Leaves out what the producer of the given columns cannot know about.
     */
    StreamRequirement constrainTo(List<Symbol> columns)
    {
        if (partitionedOn.isEmpty()) {
            return this;
        }
        if (exactColumns) {
            return columns.containsAll(partitionedOn.get()) ? this : ANY;
        }
        List<Symbol> common = partitionedOn.get().stream()
                .filter(columns::contains)
                .collect(toImmutableList());
        if (common.isEmpty()) {
            return ANY;
        }
        if (common.size() == partitionedOn.get().size()) {
            return this;
        }
        return new StreamRequirement(kind, Optional.of(common), false, false);
    }

    boolean isSatisfiedBy(Streams streams)
    {
        if (kind.isEmpty() && partitionedOn.isEmpty()) {
            return true;
        }
        if (orderSensitive && streams.ordered()) {
            return true;
        }
        if (kind.isEmpty()) {
            if (streams.isSingle()) {
                return true;
            }
        }
        else {
            boolean satisfied = switch (kind.get()) {
                case SINGLE -> streams.kind() == SINGLE;
                case MULTIPLE -> streams.kind() != SINGLE;
                case FIXED -> streams.kind() == FIXED;
            };
            if (!satisfied) {
                return false;
            }
        }
        if (partitionedOn.isEmpty()) {
            return true;
        }
        if (exactColumns) {
            return streams.partitionedOn().equals(partitionedOn);
        }
        return streams.isPartitionedOn(partitionedOn.get());
    }
}
