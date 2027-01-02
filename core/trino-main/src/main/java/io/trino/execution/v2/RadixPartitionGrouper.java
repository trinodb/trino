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
package io.trino.execution.v2;

import java.util.List;
import java.util.function.LongConsumer;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// Groups the rows of one partition at a time for one driver.
///
/// The sources are sealed rows, which each driver reads with a grouper of its own. A caller asks for
/// one partition after another, in any order, and leaves out those without rows. All of them share one
/// table, so the caller is done with the groups of a partition before it asks for the next one.
///
/// The caller also reserves the memory. Before the grouper allocates any, it passes on the bytes that
/// it then takes in all. These can be fewer than before, but the arrays never get smaller, so the
/// caller keeps the most it has reserved until it drops the grouper.
final class RadixPartitionGrouper
{
    private final int partitionBits;
    // The partitions of the rows that are one partition here
    private final int adjacentPartitions;
    private final long maxGroups;
    private final LongConsumer reservation;
    private final long bufferBytes;
    private final RadixRows.Reader reader;
    private final RadixBatch batch;
    private final RadixGroupTable table;
    private double groupsPerRow = 1;

    /// @param rowPartitionBits the top bits of the hash that select a partition of the rows
    /// @param partitionBits the top bits that select a partition here, which is one or more adjacent partitions of the rows
    RadixPartitionGrouper(RadixAggregationLayout layout, List<RadixRows> sources, int rowPartitionBits, int partitionBits, LongConsumer reservation)
    {
        checkArgument(partitionBits <= rowPartitionBits, "partitionBits %s is more than rowPartitionBits %s", partitionBits, rowPartitionBits);
        this.partitionBits = partitionBits;
        adjacentPartitions = 1 << (rowPartitionBits - partitionBits);
        maxGroups = maxPartitionGroups(sources.stream().mapToLong(RadixRows::rowCount).sum(), partitionBits);
        this.reservation = requireNonNull(reservation, "reservation is null");
        bufferBytes = bufferBytes(layout);
        table = new RadixGroupTable(layout, sources.stream().anyMatch(RadixRows::hasNulls));
        // Room for the groups of any partition, so that a table that turns out too small grows within this
        int capacity = RadixGroupTable.capacityFor(maxGroups);
        reservation.accept(bufferBytes + table.sizeInBytes(capacity));
        reader = new RadixRows.Reader(sources);
        batch = new RadixBatch(layout);
        table.reset(capacity, partitionBits);
    }

    /// The most groups to expect in a partition.
    ///
    /// The hash spreads the groups evenly, so a partition with more rows than this has rows of the same groups.
    /// This has room for one more batch, since a table grows when not all rows of a batch fit as new groups.
    static long maxPartitionGroups(long rows, int partitionBits)
    {
        return (rows >> partitionBits) * 5 / 4 + RadixBatch.CAPACITY;
    }

    /// The bytes of a batch and a reader, next to the table
    static long bufferBytes(RadixAggregationLayout layout)
    {
        return RadixBatch.sizeInBytes(layout) + RadixRows.Reader.sizeInBytes();
    }

    /// The groups of a partition, until the next call
    ///
    /// @param rows the rows of the partition in all sources, at least one
    RadixGroupTable group(int partition, long rows)
    {
        // Most partitions are alike, since they split the hashes evenly. A table with room for a
        // batch takes a small one whole.
        long expectedGroups = min(min(rows, maxGroups), max(RadixBatch.CAPACITY, (long) (rows * groupsPerRow * 1.1)));
        int capacity = RadixGroupTable.capacityFor(expectedGroups);
        reservation.accept(bufferBytes + table.sizeInBytes(capacity));
        table.reset(capacity, partitionBits);
        for (int i = 0; i < adjacentPartitions; i++) {
            reader.open(partition * adjacentPartitions + i);
            while (reader.next(batch)) {
                while (table.needsGrowth(batch.count)) {
                    reservation.accept(bufferBytes + table.growingSizeInBytes());
                    table.grow();
                }
                table.merge(batch);
            }
        }
        groupsPerRow = (double) table.groups() / rows;
        return table;
    }
}
