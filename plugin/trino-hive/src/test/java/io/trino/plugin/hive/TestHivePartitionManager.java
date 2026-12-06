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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.metastore.HivePartition;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.PARTITION_KEY;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.spi.type.IntegerType.INTEGER;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHivePartitionManager
{
    private static final HiveColumnHandle COLUMN = createBaseColumn("a", 0, HIVE_INT, INTEGER, REGULAR, Optional.empty());
    private static final HiveColumnHandle PARTITION_COLUMN = createBaseColumn("p", 1, HIVE_INT, INTEGER, PARTITION_KEY, Optional.empty());

    @Test
    public void testConstraintsAppliedInTurnConvergeWithinCompactionThreshold()
    {
        HivePartitionManager partitionManager = new HivePartitionManager(1, 2);
        // the intersection of the two constraints has three ranges, more than the compaction threshold
        TupleDomain<HiveColumnHandle> first = domain(range(0, 10), range(20, 30));
        TupleDomain<HiveColumnHandle> second = domain(range(5, 25), range(28, 40));
        TupleDomain<HiveColumnHandle> expected = domain(range(5, 10), range(20, 30));

        HiveTableHandle handle = new HiveTableHandle("schema", "table", ImmutableMap.of(), ImmutableList.of(), ImmutableList.of(COLUMN), Optional.empty());
        handle = applyConstraint(partitionManager, handle, first);
        handle = applyConstraint(partitionManager, handle, second);
        assertThat(handle.getCompactEffectivePredicate()).isEqualTo(expected);

        // applying either constraint again leaves the predicate unchanged
        assertThat(applyConstraint(partitionManager, handle, first).getCompactEffectivePredicate()).isEqualTo(expected);
        assertThat(applyConstraint(partitionManager, handle, second).getCompactEffectivePredicate()).isEqualTo(expected);
    }

    @Test
    public void testCompactPredicateIsBuiltFromCombinedPredicate()
    {
        HivePartitionManager partitionManager = new HivePartitionManager(1, 2);
        // the second constraint has three ranges, more than the compaction threshold, and the combined predicate has one
        TupleDomain<HiveColumnHandle> first = domain(range(0, 10), range(50, 60));
        TupleDomain<HiveColumnHandle> second = domain(range(5, 6), range(20, 30), range(100, 110));
        TupleDomain<HiveColumnHandle> expected = domain(range(5, 6));

        HiveTableHandle handle = new HiveTableHandle("schema", "table", ImmutableMap.of(), ImmutableList.of(), ImmutableList.of(COLUMN), Optional.empty());
        handle = applyConstraint(partitionManager, handle, first);
        handle = applyConstraint(partitionManager, handle, second);
        assertThat(handle.getCompactEffectivePredicate()).isEqualTo(expected);
    }

    @Test
    public void testLoadedPartitionsSatisfyConstraintsAppliedEarlier()
    {
        HivePartitionManager partitionManager = new HivePartitionManager(2, 100);
        HiveTableHandle handle = new HiveTableHandle(
                "schema",
                "table",
                Optional.empty(),
                ImmutableList.of(PARTITION_COLUMN),
                ImmutableList.of(COLUMN),
                Optional.of(ImmutableList.of("p=2", "p=4", "p=10", "p=11", "p=13")),
                Optional.empty(),
                TupleDomain.all(),
                TupleDomain.all(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableSet.of(),
                ImmutableSet.of(),
                NO_ACID_TRANSACTION,
                false,
                Optional.empty());

        // more partitions match than the eager-load limit, so they are not loaded
        handle = applyConstraint(partitionManager, handle, TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_COLUMN, Domain.create(ValueSet.ofRanges(Range.equal(INTEGER, 2L), range(4, 12)), false))));
        assertThat(handle.getPartitions()).isEmpty();

        handle = applyConstraint(partitionManager, handle, TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_COLUMN, Domain.create(ValueSet.ofRanges(Range.greaterThan(INTEGER, 10L)), false))));
        assertThat(handle.getPartitions().orElseThrow())
                .extracting(HivePartition::getPartitionId)
                .containsExactly("p=11");
    }

    private static HiveTableHandle applyConstraint(HivePartitionManager partitionManager, HiveTableHandle handle, TupleDomain<HiveColumnHandle> predicate)
    {
        Constraint constraint = new Constraint(predicate.transformKeys(ColumnHandle.class::cast));
        // the metastore is not used, since the handles are unpartitioned or already list their partition names
        HivePartitionResult partitionResult = partitionManager.getPartitions(null, handle, constraint, SESSION);
        return partitionManager.applyPartitionResult(handle, partitionResult, constraint, partitionResult.getPrepared());
    }

    private static TupleDomain<HiveColumnHandle> domain(Range... ranges)
    {
        return TupleDomain.withColumnDomains(ImmutableMap.of(COLUMN, Domain.create(ValueSet.ofRanges(ImmutableList.copyOf(ranges)), false)));
    }

    private static Range range(long low, long high)
    {
        return Range.range(INTEGER, low, true, high, true);
    }
}
