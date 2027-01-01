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
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Any;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Broadcast;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Colocated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Exchanged;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.HashWithReplicatedNulls;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Source;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec.Grouped;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec.Ungrouped;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.SortKey;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;
import io.trino.testing.TestingTransactionHandle;
import it.unimi.dsi.fastutil.ints.IntImmutableList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static java.util.Arrays.stream;
import static org.assertj.core.api.Assertions.assertThat;

final class TestPhysicalPropertySet
{
    private static final int A = 0;
    private static final int B = 1;
    private static final int C = 2;

    private static final RowConstraints NO_CONSTRAINTS = RowConstraints.none();

    @Test
    void testDistributionLattice()
    {
        DistributionSpec hash = hash(A);
        DistributionSpec hashWithNulls = new HashWithReplicatedNulls(A, FIXED_HASH_DISTRIBUTION);
        DistributionSpec colocated = colocated(A);
        DistributionSpec exchangedColocated = new Colocated(SymbolSet.of(A), true);
        List<DistributionSpec> all = ImmutableList.of(new Any(), new Single(), new Distributed(), new Source(), new Exchanged(), hash, colocated, exchangedColocated, new Broadcast(), hashWithNulls);

        assertThat(satisfiedBy(new Any(), all)).containsExactly(new Any(), new Single(), new Distributed(), new Source(), new Exchanged(), hash, colocated, exchangedColocated);
        assertThat(satisfiedBy(new Single(), all)).containsExactly(new Single());
        assertThat(satisfiedBy(new Distributed(), all)).containsExactly(new Distributed(), new Source(), new Exchanged(), hash, colocated, exchangedColocated);
        assertThat(satisfiedBy(new Source(), all)).containsExactly(new Source());
        assertThat(satisfiedBy(new Exchanged(), all)).containsExactly(new Exchanged(), hash, exchangedColocated);
        // Knowing which rows are together does not tell where a join would find them
        assertThat(satisfiedBy(hash, all)).containsExactly(hash);
        assertThat(satisfiedBy(colocated, all)).containsExactly(hash, colocated, exchangedColocated);
        assertThat(satisfiedBy(exchangedColocated, all)).containsExactly(hash, exchangedColocated);
        assertThat(satisfiedBy(new Broadcast(), all)).containsExactly(new Broadcast());
        assertThat(satisfiedBy(hashWithNulls, all)).containsExactly(hashWithNulls);
    }

    private static List<DistributionSpec> satisfiedBy(DistributionSpec required, List<DistributionSpec> delivered)
    {
        return delivered.stream()
                .filter(distribution -> distribution.satisfies(required, NO_CONSTRAINTS))
                .collect(toImmutableList());
    }

    @Test
    void testHashKeys()
    {
        // grouping only needs rows of a group to be together, so fewer keys are fine
        assertThat(hash(A).satisfies(colocated(A, B), NO_CONSTRAINTS)).isTrue();
        assertThat(hash(B, A).satisfies(colocated(A, B), NO_CONSTRAINTS)).isTrue();
        assertThat(hash(A, B).satisfies(colocated(A), NO_CONSTRAINTS)).isFalse();
        assertThat(colocated(A).satisfies(colocated(A, B), NO_CONSTRAINTS)).isTrue();
        assertThat(colocated(A, B).satisfies(colocated(A), NO_CONSTRAINTS)).isFalse();

        // the two sides of a join must hash the same values in the same order
        assertThat(hash(A, B).satisfies(hash(A, B), NO_CONSTRAINTS)).isTrue();
        assertThat(hash(A).satisfies(hash(A, B), NO_CONSTRAINTS)).isFalse();
        assertThat(hash(B, A).satisfies(hash(A, B), NO_CONSTRAINTS)).isFalse();
    }

    @Test
    void testHashKeysWithConstraints()
    {
        RowConstraints equalSymbols = NO_CONSTRAINTS.withEquivalent(A, B);
        assertThat(hash(A).satisfies(hash(B), equalSymbols)).isTrue();
        assertThat(hash(A).satisfies(colocated(B, C), equalSymbols)).isTrue();

        RowConstraints constantSymbol = NO_CONSTRAINTS.withConstants(SymbolSet.of(A));
        assertThat(hash(A, B).satisfies(colocated(B), constantSymbol)).isTrue();
        // leaving a constant out of a hash changes which partition a row goes to
        assertThat(hash(A, B).satisfies(hash(B), constantSymbol)).isFalse();
    }

    @Test
    void testBuckets()
    {
        PartitioningHandle function = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(TestingTransactionHandle.create()), new ConnectorPartitioningHandle() {});
        Hash buckets = new Hash(IntImmutableList.of(A), function);

        // rows with the same key are in the same bucket, but not where an exchange with another function sends them
        assertThat(buckets.satisfies(colocated(A, B), NO_CONSTRAINTS)).isTrue();
        assertThat(buckets.satisfies(buckets, NO_CONSTRAINTS)).isTrue();
        assertThat(buckets.satisfies(hash(A), NO_CONSTRAINTS)).isFalse();
        assertThat(new HashWithReplicatedNulls(A, function).satisfies(new HashWithReplicatedNulls(A, FIXED_HASH_DISTRIBUTION), NO_CONSTRAINTS)).isFalse();

        // the stage can have a scan
        assertThat(buckets.satisfies(new Distributed(), NO_CONSTRAINTS)).isTrue();
        assertThat(buckets.satisfies(new Exchanged(), NO_CONSTRAINTS)).isFalse();
        assertThat(buckets.satisfies(new Colocated(SymbolSet.of(A), true), NO_CONSTRAINTS)).isFalse();
        assertThat(buckets.withoutKeys()).isEqualTo(new Distributed());
    }

    @Test
    void testOrdering()
    {
        OrderingSpec ab = ordering(ascending(A), ascending(B));
        assertThat(ab.satisfies(new Unordered(), NO_CONSTRAINTS)).isTrue();
        assertThat(ab.satisfies(ordering(ascending(A)), NO_CONSTRAINTS)).isTrue();
        assertThat(ab.satisfies(ab, NO_CONSTRAINTS)).isTrue();
        assertThat(ab.satisfies(ordering(ascending(B)), NO_CONSTRAINTS)).isFalse();
        assertThat(ab.satisfies(ordering(new SortKey(A, DESC_NULLS_LAST)), NO_CONSTRAINTS)).isFalse();
        assertThat(ab.satisfies(ordering(ascending(A), ascending(B), ascending(C)), NO_CONSTRAINTS)).isFalse();
        assertThat(new Unordered().satisfies(ab, NO_CONSTRAINTS)).isFalse();
    }

    @Test
    void testOrderingIgnoresKeysThatBreakNoTies()
    {
        // b has the same value in all rows with the same a
        RowConstraints dependency = NO_CONSTRAINTS.withUniqueKey(SymbolSet.of(A), SymbolSet.of(A, B));
        assertThat(ordering(ascending(A)).satisfies(ordering(ascending(A), ascending(B)), dependency)).isTrue();
        assertThat(ordering(ascending(A), ascending(B), ascending(C)).satisfies(ordering(ascending(A), ascending(C)), dependency)).isTrue();
        assertThat(ordering(ascending(B)).satisfies(ordering(ascending(A)), dependency)).isFalse();

        RowConstraints constant = NO_CONSTRAINTS.withConstants(SymbolSet.of(A));
        assertThat(ordering(ascending(B)).satisfies(ordering(ascending(A), ascending(B)), constant)).isTrue();
        assertThat(ordering(ascending(A), ascending(B)).satisfies(ordering(ascending(B)), constant)).isTrue();
        assertThat(new Unordered().satisfies(ordering(ascending(A)), constant)).isTrue();

        RowConstraints equalSymbols = NO_CONSTRAINTS.withEquivalent(A, B);
        assertThat(ordering(ascending(B)).satisfies(ordering(ascending(A), ascending(B)), equalSymbols)).isTrue();
    }

    @Test
    void testGrouping()
    {
        assertThat(grouping(A, B).satisfies(grouping(B, A), NO_CONSTRAINTS)).isTrue();
        assertThat(grouping(A, B).satisfies(grouping(A), NO_CONSTRAINTS)).isFalse();
        assertThat(grouping(A).satisfies(grouping(A, B), NO_CONSTRAINTS)).isFalse();
        assertThat(grouping(A).satisfies(new Ungrouped(), NO_CONSTRAINTS)).isTrue();
        assertThat(new Ungrouped().satisfies(grouping(A), NO_CONSTRAINTS)).isFalse();

        RowConstraints dependency = NO_CONSTRAINTS.withUniqueKey(SymbolSet.of(A), SymbolSet.of(A, B));
        assertThat(grouping(A).satisfies(grouping(A, B), dependency)).isTrue();
    }

    @Test
    void testOrderingImpliesGrouping()
    {
        PropertyPool pool = new PropertyPool();
        PhysicalPropertySet sorted = pool.properties(new Distributed(), ordering(ascending(B), ascending(A), ascending(C)));

        assertThat(sorted.satisfies(pool.properties(new Distributed(), new Unordered(), grouping(B)), NO_CONSTRAINTS)).isTrue();
        assertThat(sorted.satisfies(pool.properties(new Distributed(), new Unordered(), grouping(A, B)), NO_CONSTRAINTS)).isTrue();
        assertThat(sorted.satisfies(pool.properties(new Distributed(), new Unordered(), grouping(A)), NO_CONSTRAINTS)).isFalse();
        assertThat(sorted.satisfies(pool.properties(new Distributed(), new Unordered(), grouping(B, C)), NO_CONSTRAINTS)).isFalse();
        assertThat(sorted.satisfies(pool.properties(new Single(), new Unordered(), grouping(B)), NO_CONSTRAINTS)).isFalse();
    }

    @Test
    void testPoolReturnsSameInstance()
    {
        PropertyPool pool = new PropertyPool();
        PhysicalPropertySet properties = pool.properties(hash(A, B), ordering(ascending(A)), grouping(A));
        assertThat(pool.properties(hash(A, B), ordering(ascending(A)), grouping(A))).isSameAs(properties);
        assertThat(pool.properties(colocated(A, B), ordering(ascending(A)), grouping(A))).isNotSameAs(properties);

        assertThat(pool.goal(properties)).isSameAs(pool.goal(properties));
        assertThat(pool.goalWithoutExchange(properties)).isNotSameAs(pool.goal(properties));
        assertThat(pool.goalWithoutExchange(properties).properties()).isSameAs(properties);
    }

    private static DistributionSpec hash(int... keys)
    {
        return new Hash(new IntImmutableList(keys));
    }

    private static DistributionSpec colocated(int... keys)
    {
        return new Colocated(SymbolSet.of(keys), false);
    }

    private static OrderingSpec ordering(SortKey... keys)
    {
        return new Sorted(stream(keys).collect(toImmutableList()));
    }

    private static SortKey ascending(int symbol)
    {
        return new SortKey(symbol, ASC_NULLS_LAST);
    }

    private static LocalGroupingSpec grouping(int... symbols)
    {
        return new Grouped(SymbolSet.of(symbols));
    }
}
