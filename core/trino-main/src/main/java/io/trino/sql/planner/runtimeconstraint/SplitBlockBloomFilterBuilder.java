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
package io.trino.sql.planner.runtimeconstraint;

import com.google.common.collect.ImmutableList;
import io.trino.spi.type.Type;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.Partition;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.BLOCK_BYTES;
import static io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.LONGS_PER_BLOCK;
import static io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.MIN_BITS_PER_KEY;
import static io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.bitMask;
import static io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.blockOffset;
import static io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.fold;
import static io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.remix;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;

/// The split-block Bloom filter of one join task's build keys, shared by the task's build drivers.
///
/// Drivers insert stock raw row hashes concurrently. The slab is allocated at its capacity on the first insert, and
/// [#build] folds it to the width its row count needs, which is the same filter as one built at that width. Once more rows
/// arrive than the capacity holds at [PartitionedBloomPayload#MIN_BITS_PER_KEY] bits per key, the builder abandons the
/// filter: it drops the slab at once, ignores later inserts, and builds a partition that passes every key.
public final class SplitBlockBloomFilterBuilder
{
    /// The largest slab, which still fits the 16 MB contribution fetch after base64 and JSON.
    public static final int MAX_SLAB_BYTES = 8 * 1024 * 1024;
    private static final int BITS_PER_KEY = 10;
    private static final VarHandle SLAB_LONGS = MethodHandles.arrayElementVarHandle(long[].class);

    private final int slabCapacityBytes;
    private final long maxRows;
    private final AtomicLong rowCount = new AtomicLong();
    // null until the first insert, and again once abandoned or built; written only while holding this
    private volatile long[] slab;
    private volatile boolean abandoned;
    private volatile boolean built;

    public SplitBlockBloomFilterBuilder(int slabCapacityBytes)
    {
        checkArgument(slabCapacityBytes >= BLOCK_BYTES && Integer.bitCount(slabCapacityBytes) == 1, "slab capacity must be a power of two of at least %s bytes: %s", BLOCK_BYTES, slabCapacityBytes);
        this.slabCapacityBytes = slabCapacityBytes;
        this.maxRows = (long) slabCapacityBytes * Byte.SIZE / MIN_BITS_PER_KEY;
    }

    /// The slab capacity of each of `partitionCount` partitions sharing a budget of `budgetBytes`: the largest power of two
    /// that fits both the budget share and [#MAX_SLAB_BYTES], and at least one block.
    public static int slabCapacity(long budgetBytes, int partitionCount)
    {
        checkArgument(budgetBytes >= 0, "budgetBytes is negative");
        checkArgument(partitionCount > 0, "partitionCount must be positive");
        long share = min(budgetBytes / partitionCount, MAX_SLAB_BYTES);
        return (int) max(BLOCK_BYTES, Long.highestOneBit(share));
    }

    public void insert(long rawHash)
    {
        if (abandoned) {
            return;
        }
        if (rowCount.incrementAndGet() > maxRows) {
            abandon();
            return;
        }
        long[] slab = slab();
        if (slab != null) {
            insert(slab, rawHash);
        }
    }

    public void insert(long[] rawHashes, int count)
    {
        checkArgument(count >= 0 && count <= rawHashes.length, "invalid count %s for %s hashes", count, rawHashes.length);
        if (count == 0 || abandoned) {
            return;
        }
        if (rowCount.addAndGet(count) > maxRows) {
            abandon();
            return;
        }
        long[] slab = slab();
        if (slab == null) {
            return;
        }
        for (int i = 0; i < count; i++) {
            insert(slab, rawHashes[i]);
        }
    }

    /// Whether the builder dropped its slab, because the build had too many rows for it or a build that could not finish
    /// called [#abandon], so it builds a partition that passes every key.
    public boolean isAbandoned()
    {
        return abandoned;
    }

    /// The bytes of the slab, which is held from the first insert until the builder abandons the filter or builds it.
    public long getRetainedSizeInBytes()
    {
        return sizeOf(slab);
    }

    /// Builds the one-partition payload of this filter, folded to `pow2ceil(rows * 10 / 8)` bytes within one block and the
    /// capacity. A build without rows gives an empty one-block slab, which rejects every key. An abandoned builder gives a
    /// partition that passes every key.
    ///
    /// The caller guarantees that every insert into a filter it has not abandoned happens-before the build, and inserts
    /// nothing after it. Inserts into an abandoned filter do nothing, even after the build.
    public synchronized PartitionedBloomPayload build(int partition, int partitionCount, List<Type> keyTypes)
    {
        checkState(!built, "filter already built");
        built = true;
        long[] slab = this.slab;
        this.slab = null;
        Partition result;
        if (abandoned) {
            result = Partition.passAll(partition);
        }
        else {
            long rows = rowCount.get();
            int slabLongs = sizedSlabBytes(rows, slabCapacityBytes) / Long.BYTES;
            if (slab == null) {
                checkState(rows == 0, "rows were counted without a slab");
                slab = new long[slabLongs];
            }
            result = new Partition(partition, rows, fold(slab, slabLongs));
        }
        return new PartitionedBloomPayload(partitionCount, keyTypes, ImmutableList.of(result));
    }

    private static int sizedSlabBytes(long rows, int slabCapacityBytes)
    {
        long bytes = rows * BITS_PER_KEY / Byte.SIZE;
        long powerOfTwo = bytes <= 1 ? 1 : Long.highestOneBit(bytes - 1) << 1;
        return clamp(powerOfTwo, BLOCK_BYTES, slabCapacityBytes);
    }

    private long[] slab()
    {
        long[] slab = this.slab;
        if (slab == null) {
            slab = allocate();
        }
        return slab;
    }

    private synchronized long[] allocate()
    {
        // a driver may still insert after another abandons the filter and builds it
        if (abandoned) {
            return null;
        }
        checkState(!built, "filter already built");
        if (slab == null) {
            slab = new long[slabCapacityBytes / Long.BYTES];
        }
        return slab;
    }

    /// Drops the slab at once and ignores later inserts, so the builder builds a partition that passes every key. A build
    /// that cannot finish abandons the filter to free its slab.
    public void abandon()
    {
        if (abandoned) {
            return;
        }
        synchronized (this) {
            abandoned = true;
            slab = null;
        }
    }

    private static void insert(long[] slab, long rawHash)
    {
        long hash = remix(rawHash);
        int offset = blockOffset(hash, slab.length);
        int key = (int) hash;
        for (int i = 0; i < LONGS_PER_BLOCK; i++) {
            long mask = bitMask(key, i);
            // bits are only ever set, so a long that already holds them needs no atomic update
            if (((long) SLAB_LONGS.getOpaque(slab, offset + i) & mask) != mask) {
                SLAB_LONGS.getAndBitwiseOr(slab, offset + i, mask);
            }
        }
    }
}
