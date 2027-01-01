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

import io.trino.sql.planner.PartitioningHandle;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.function.IntUnaryOperator;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static java.util.Objects.requireNonNull;

/**
 * How the rows of a relation are spread over the tasks of a stage.
 * <p>
 * The same type describes what an operator requires of its input and what a plan delivers.
 * {@link #satisfies} is the partial order between the two:
 * <ul>
 *     <li>{@link Single}, {@link Hash} and {@link Replicated} tell which tasks have a row. {@link Hash} is a fact about every row, so
 *     two relations with the same one can be joined.</li>
 *     <li>{@link Colocated} only tells which rows are on the same task. That is enough to group them, and leaves a plan the choice
 *     among many kinds of {@link Hash}. A plan delivers it only as long as its inputs have not been chosen.</li>
 *     <li>{@link Scattered} tells nothing about a row, only what else the stage can run.</li>
 *     <li>{@link Any} does not even tell whether there is more than one task.</li>
 * </ul>
 */
public sealed interface DistributionSpec
{
    /**
     * Every row is on exactly one task, and nothing else is known.
     */
    record Any()
            implements DistributionSpec {}

    /**
     * All rows are on one task.
     */
    record Single()
            implements DistributionSpec {}

    /**
     * Rows are spread over many tasks, and it is not known how. The kinds differ in where the rows of the stage come from, which decides
     * what it can run besides:
     * <pre>
     *     Distributed       any stage
     *       Source          a stage that only scans tables
     *       Exchanged       a stage that only reads from exchanges
     * </pre>
     * Each of them can be used where one further out is asked for.
     */
    sealed interface Scattered
            extends DistributionSpec
            permits Distributed,
                    Exchanged,
                    Source {}

    /**
     * Rows are spread over many tasks in an arbitrary way.
     */
    record Distributed()
            implements Scattered {}

    /**
     * Rows are on the tasks that read their splits. The stage has no other partitioning, so it can also run
     * other scans of the same catalog.
     */
    record Source()
            implements Scattered {}

    /**
     * Rows are on the tasks that an exchange has hashed them to, on keys that are unknown or do not
     * matter. The stage has no scan, so it can also run other plans like this.
     */
    record Exchanged()
            implements Scattered {}

    /**
     * Rows are spread over many tasks by a hash of exactly these keys, in this order. Another relation with equal keys and the
     * same function has its matching rows on the same task, which is what a partitioned join needs.
     *
     * @param keys the symbols rows are hashed on
     * @param function the function that chooses the task for the values of the keys. A bucketed table comes
     *         with a function of its connector.
     */
    record Hash(IntImmutableList keys, PartitioningHandle function)
            implements DistributionSpec
    {
        public Hash
        {
            requireNonNull(keys, "keys is null");
            requireNonNull(function, "function is null");
            checkArgument(!keys.isEmpty(), "keys is empty");
        }

        /**
         * Creates a distribution that uses the hash function of the engine.
         */
        public Hash(IntImmutableList keys)
        {
            this(keys, FIXED_HASH_DISTRIBUTION);
        }

        public Hash mapKeys(IntUnaryOperator mapping)
        {
            int[] mapped = new int[keys.size()];
            boolean changed = false;
            for (int i = 0; i < mapped.length; i++) {
                mapped[i] = mapping.applyAsInt(keys.getInt(i));
                changed |= mapped[i] != keys.getInt(i);
            }
            return changed ? new Hash(new IntImmutableList(mapped), function) : this;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof Hash hash && keys.equals(hash.keys) && function.equals(hash.function);
        }

        @Override
        public int hashCode()
        {
            // The hash of the function is slow to calculate, and nearly all distributions have the same one
            return keys.hashCode();
        }

        /**
         * Returns whether the rows come from exchanges. With the function of a connector, a stage can also
         * scan bucketed tables, and then it cannot run plans that use another function.
         */
        public boolean isExchanged()
        {
            return function.getCatalogHandle().isEmpty();
        }

        /**
         * Returns what is left when the rows are not grouped by the keys anymore.
         */
        public DistributionSpec withoutKeys()
        {
            return isExchanged() ? new Exchanged() : new Distributed();
        }

        private boolean isPartitionedOn(Hash required, RowConstraints constraints)
        {
            if (!function.equals(required.function) || keys.size() != required.keys.size()) {
                return false;
            }
            for (int i = 0; i < keys.size(); i++) {
                if (!constraints.areEqual(keys.getInt(i), required.keys.getInt(i))) {
                    return false;
                }
            }
            return true;
        }
    }

    /**
     * Rows that agree on all keys are on the same task. It is not known how the tasks are chosen, so this is of no use to join
     * two relations. A {@link Hash} of some of the keys, in any order, does this too.
     *
     * @param exchanged whether the rows come from exchanges, see {@link Exchanged}. Several inputs of a union that are grouped by
     *         different keys can only run in one stage if none of them scans the buckets of a table.
     */
    record Colocated(SymbolSet keys, boolean exchanged)
            implements DistributionSpec
    {
        public Colocated
        {
            requireNonNull(keys, "keys is null");
            checkArgument(!keys.isEmpty(), "keys is empty");
        }

        /**
         * Returns what is left when the rows are not grouped by the keys anymore.
         */
        public DistributionSpec withoutKeys()
        {
            return exchanged ? new Exchanged() : new Distributed();
        }

        /**
         * Returns whether rows with equal values of the keys also have the same value of a symbol. Then its value can choose
         * their task.
         */
        private boolean determines(int symbol, RowConstraints constraints)
        {
            return keys.contains(symbol) || constraints.isConstant(symbol) || constraints.findEqual(symbol, keys) >= 0;
        }
    }

    /**
     * Some rows are on more than one task. No operator returns such rows, so only an exchange delivers them.
     */
    sealed interface Replicated
            extends DistributionSpec
            permits Broadcast, HashWithReplicatedNulls {}

    /**
     * Rows are spread by a hash of the key, except that rows with a null key, and one arbitrary row, are
     * on every task. The filtering source of a partitioned {@code LogicalMarkIn} needs this, because the
     * result of {@code IN} without a match is {@code NULL} instead of {@code FALSE} if there is a null.
     */
    record HashWithReplicatedNulls(int key, PartitioningHandle function)
            implements Replicated
    {
        public HashWithReplicatedNulls
        {
            checkArgument(key >= 0, "key is negative");
            requireNonNull(function, "function is null");
        }
    }

    /**
     * Every task has a copy of all rows.
     */
    record Broadcast()
            implements Replicated {}

    /**
     * Returns whether all rows are on the same task, and there are no others.
     */
    default boolean isSingleTask()
    {
        return switch (this) {
            case Single _ -> true;
            case Any _, Scattered _, Hash _, Colocated _, Replicated _ -> false;
        };
    }

    /**
     * Returns whether a relation with this distribution can be used where {@code required} is asked for.
     */
    default boolean satisfies(DistributionSpec required, RowConstraints constraints)
    {
        return switch (required) {
            case Any _ -> switch (this) {
                case Any _, Single _, Scattered _, Hash _, Colocated _ -> true;
                case Replicated _ -> false;
            };
            case Distributed _ -> switch (this) {
                case Scattered _, Hash _, Colocated _ -> true;
                case Any _, Single _, Replicated _ -> false;
            };
            case Exchanged _ -> switch (this) {
                case Exchanged _ -> true;
                case Hash hash -> hash.isExchanged();
                case Colocated colocated -> colocated.exchanged();
                case Any _, Single _, Distributed _, Source _, Replicated _ -> false;
            };
            case Hash requiredHash -> this instanceof Hash hash && hash.isPartitionedOn(requiredHash, constraints);
            case Colocated colocated -> switch (this) {
                case Hash hash -> (hash.isExchanged() || !colocated.exchanged()) && hash.keys().intStream().allMatch(key -> colocated.determines(key, constraints));
                case Colocated(SymbolSet keys, boolean exchanged) -> (exchanged || !colocated.exchanged()) && keys.stream().allMatch(key -> colocated.determines(key, constraints));
                case Any _, Single _, Scattered _, Replicated _ -> false;
            };
            case HashWithReplicatedNulls(int requiredKey, PartitioningHandle requiredFunction) -> this instanceof HashWithReplicatedNulls(int key, PartitioningHandle function) &&
                    function.equals(requiredFunction) &&
                    constraints.areEqual(key, requiredKey);
            case Single _, Source _, Broadcast _ -> equals(required);
        };
    }
}
